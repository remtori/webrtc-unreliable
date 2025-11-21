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

enum SignalEvent {
	Message((String, Vec<u8>)),
	Error(String),
	Closed,
}

#[napi]
impl NativeWebrtcUnreliableServer {
	#[napi]
	pub async fn create(
		listen_addr: String,
		public_addr: String,
		on_event: ThreadsafeFunction<
			FnArgs<(u32, String, Option<Buffer>)>,
			(),
			FnArgs<(u32, String, Option<Buffer>)>,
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
		let server = imp::tokio::new_server(listen_addr, public_addr)?;
		let session = server.session_endpoint();

		tokio::spawn(async move {
			Self::run(server, send_rx, move |ev| match ev {
				SignalEvent::Message((remote_addr, message)) => {
					let message_buf = Buffer::from(message);
					on_event.call(
						FnArgs::from((0u32, remote_addr, Some(message_buf))),
						ThreadsafeFunctionCallMode::NonBlocking,
					);
				}
				SignalEvent::Error(err_msg) => {
					on_event.call(
						FnArgs::from((1u32, err_msg, None)),
						ThreadsafeFunctionCallMode::NonBlocking,
					);
				}
				SignalEvent::Closed => {
					on_event.call(
						FnArgs::from((2u32, String::from("Connection closed"), None)),
						ThreadsafeFunctionCallMode::NonBlocking,
					);
				}
			})
			.await
		});

		Ok(Self { session, send_tx })
	}

	#[napi(ts_args_type = "sdpDescriptor: Buffer")]
	pub async fn accept(&self, sdp_descriptor: Buffer) -> Result<String> {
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

	#[napi(ts_args_type = "remoteAddr: string, message: Buffer")]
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
		mut emit: impl FnMut(SignalEvent) + Send + 'static,
	) {
		let mut message_buf = Vec::new();
		'mainloop: loop {
			let received = match server.recv().await {
				Ok(received) => {
					message_buf.clear();
					message_buf.extend(received.message.as_ref());
					Some((received.message_type, received.remote_addr))
				}
				Err(err) => {
					emit(SignalEvent::Error(format!(
						"could not receive RTC message: {:?}",
						err
					)));
					None
				}
			};

			if let Some((_, remote_addr)) = received {
				let remote_addr_str = remote_addr.to_string();
				emit(SignalEvent::Message((remote_addr_str, message_buf.clone())));
			}

			loop {
				match sender_rx.try_recv() {
					Ok(msg) => match msg {
						SignalMessage::Send((remote_addr, message)) => {
							if let Err(err) =
								server.queue_send(&message, imp::MessageType::Binary, &remote_addr)
							{
								emit(SignalEvent::Error(format!(
									"could not send message to {}: {:?}",
									remote_addr, err
								)));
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

			if let Err(err) = server.flush_send().await {
				emit(SignalEvent::Error(format!(
					"error flushing send queue: {}",
					err
				)));
			}
		}

		emit(SignalEvent::Closed);
	}
}
