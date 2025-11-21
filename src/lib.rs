#![deny(clippy::all)]

use napi::{
	bindgen_prelude::*,
	threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode},
	tokio::{self, sync::mpsc},
};
use napi_derive::napi;
use std::net::{AddrParseError, SocketAddr};

mod imp;

#[napi]
pub struct NativeWebrtcUnreliableServer {
	session: imp::SessionEndpoint,
	send_tx: mpsc::UnboundedSender<SignalMessage>,
}

enum SignalMessage {
	Send((SocketAddr, Vec<u8>)),
	Kick(SocketAddr),
	Stop,
}

#[napi]
impl NativeWebrtcUnreliableServer {
	#[napi(
		factory,
		ts_args_type = "listenAddress: string, publicAddress: string, onPacket: (remoteAddr: string, message: Uint8Array) => void"
	)]
	pub async fn create(
		listen_addr: String,
		public_addr: String,
		on_packet: ThreadsafeFunction<
			FnArgs<(String, Uint8Array)>,
			(),
			FnArgs<(String, Uint8Array)>,
			Status,
			false,
		>,
	) -> Result<Self> {
		static LOGGER_INIT: std::sync::Once = std::sync::Once::new();
		LOGGER_INIT.call_once(|| {
			env_logger::builder()
				.format_timestamp_secs()
				.filter_level(log::LevelFilter::Info)
				.init();
		});

		let listen_addr: SocketAddr = listen_addr.parse().map_err(|e: AddrParseError| {
			std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
		})?;
		let public_addr: SocketAddr = public_addr.parse().map_err(|e: AddrParseError| {
			std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
		})?;

		let (send_tx, send_rx) = mpsc::unbounded_channel();
		let (session_tx, mut session_rx) = mpsc::channel(1);

		tokio::spawn(async move {
			let server = imp::tokio::new_server(listen_addr, public_addr)?;
			session_tx.send(server.session_endpoint()).await.unwrap();

			Self::run(server, send_rx, move |remote_addr, message| {
				let message_buf = Uint8Array::from(Buffer::from(message));
				on_packet.call(
					FnArgs::from((remote_addr, message_buf)),
					ThreadsafeFunctionCallMode::NonBlocking,
				);
			})
			.await
		});

		let session = session_rx.recv().await.unwrap();
		Ok(Self { session, send_tx })
	}

	#[napi(ts_args_type = "sdpDescriptor: Uint8Array")]
	pub async fn accept_connection(&self, sdp_descriptor: Buffer) -> Result<String> {
		use imp::SessionError;

		let sdp_response = self.session.session_request(sdp_descriptor).await.map_err(
			|e: SessionError| match e {
				SessionError::Disconnected => std::io::Error::new(
					std::io::ErrorKind::ConnectionAborted,
					"Session disconnected",
				),
				SessionError::StreamError(err) => std::io::Error::other(err),
			},
		)?;

		Ok(sdp_response)
	}

	#[napi(ts_args_type = "remoteAddr: string, message: Uint8Array")]
	pub fn send(&self, remote_addr: String, message: Buffer) -> Result<()> {
		let remote_addr: SocketAddr = remote_addr.parse().map_err(|e: AddrParseError| {
			std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
		})?;

		self.send_tx
			.send(SignalMessage::Send((remote_addr, message.to_vec())))
			.map_err(|e| Error::from_reason(e.to_string()))
	}

	#[napi(ts_args_type = "remoteAddr: string")]
	pub fn kick(&self, remote_addr: String) -> Result<()> {
		let remote_addr: SocketAddr = remote_addr.parse().map_err(|e: AddrParseError| {
			std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
		})?;

		self.send_tx
			.send(SignalMessage::Kick(remote_addr))
			.map_err(|e| Error::from_reason(e.to_string()))
	}

	#[napi]
	pub fn stop(&self) -> Result<()> {
		self.send_tx
			.send(SignalMessage::Stop)
			.map_err(|e| Error::from_reason(e.to_string()))
	}

	async fn run(
		mut server: imp::Server<imp::tokio::Runtime>,
		mut sender_rx: mpsc::UnboundedReceiver<SignalMessage>,
		mut on_packet: impl FnMut(String, Vec<u8>) + Send + 'static,
	) -> Result<()> {
		let mut message_buf = Vec::new();
		'mainloop: loop {
			let received = match server.recv().await {
				Ok(received) => {
					message_buf.clear();
					message_buf.extend(received.message.as_ref());
					Some((received.message_type, received.remote_addr))
				}
				Err(err) => {
					log::warn!("could not receive RTC message: {:?}", err);
					None
				}
			};

			if let Some((_, remote_addr)) = received {
				let remote_addr_str = remote_addr.to_string();
				on_packet(remote_addr_str, message_buf.clone());
			}

			loop {
				match sender_rx.try_recv() {
					Ok(msg) => match msg {
						SignalMessage::Send((remote_addr, message)) => {
							if let Err(err) =
								server.queue_send(&message, imp::MessageType::Binary, &remote_addr)
							{
								log::warn!("could not send message to {}: {:?}", remote_addr, err);
							}
						}
						SignalMessage::Kick(remote_addr) => {
							server.disconnect(&remote_addr);
						}
						SignalMessage::Stop => {
							break 'mainloop;
						}
					},
					Err(err) => match err {
						mpsc::error::TryRecvError::Empty => break,
						mpsc::error::TryRecvError::Disconnected => break 'mainloop,
					},
				};
			}

			server.flush_send().await?;
		}

		Ok(())
	}
}
