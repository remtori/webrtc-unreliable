#![deny(clippy::all)]

use napi::{
    bindgen_prelude::*,
    threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode},
    tokio::sync::{mpsc, Mutex},
};
use napi_derive::napi;
use std::net::{AddrParseError, SocketAddr};

mod imp;

#[napi(js_name = "WebrtcUnreliableServer")]
pub struct JsWebrtcUnreliableServer {
    start_state: Mutex<
        Option<(
            imp::Server<imp::tokio::Runtime>,
            mpsc::UnboundedReceiver<SignalMessage>,
        )>,
    >,
    session: imp::SessionEndpoint,
    send_tx: mpsc::UnboundedSender<SignalMessage>,
}

enum SignalMessage {
    Send((SocketAddr, Vec<u8>)),
    Kick(SocketAddr),
}

#[napi]
impl JsWebrtcUnreliableServer {
    #[napi(constructor)]
    pub fn new(listen_addr: String, public_addr: String) -> Result<Self> {
        let listen_addr: SocketAddr = listen_addr.parse().map_err(|e: AddrParseError| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
        })?;
        let public_addr: SocketAddr = public_addr.parse().map_err(|e: AddrParseError| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
        })?;

        let server = imp::tokio::new_server(listen_addr, public_addr)?;
        let session = server.session_endpoint();
        let (send_tx, send_rx) = mpsc::unbounded_channel();

        Ok(Self {
            start_state: Mutex::new(Some((server, send_rx))),
            session,
            send_tx,
        })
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

    #[napi]
    pub fn kick(&self, remote_addr: String) -> Result<()> {
        let remote_addr: SocketAddr = remote_addr.parse().map_err(|e: AddrParseError| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
        })?;

        self.send_tx
            .send(SignalMessage::Kick(remote_addr))
            .map_err(|e| Error::from_reason(e.to_string()))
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

    #[napi(ts_args_type = "onPacketRecv: (remoteAddr: string, message: Uint8Array) => void")]
    pub async fn start(&self, on_packet_recv: ThreadsafeFunction<(String, Buffer)>) -> Result<()> {
        let (mut server, mut recv_rx) = {
            let mut start_state = self.start_state.lock().await;
            let Some((server, recv_rx)) = start_state.take() else {
                return Err(Error::from_reason("Server already started"));
            };

            (server, recv_rx)
        };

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
                let message_buf = Buffer::from(message_buf.clone());
                let remote_addr_str = remote_addr.to_string();
                on_packet_recv.call(
                    Ok((remote_addr_str, message_buf)),
                    ThreadsafeFunctionCallMode::Blocking,
                );
            }

            loop {
                match recv_rx.try_recv() {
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
