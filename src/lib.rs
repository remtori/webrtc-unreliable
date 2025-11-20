#![deny(clippy::all)]

use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::net::{AddrParseError, SocketAddr};

mod webrtc_unreliable_impl;

#[napi]
pub fn plus_100(input: u32) -> u32 {
    input + 100
}

#[napi(js_name = "WebrtcServer")]
pub struct JsWebrtcServer {
    inner: webrtc_unreliable_impl::Server<webrtc_unreliable_impl::tokio::Runtime>,
    session: webrtc_unreliable_impl::SessionEndpoint,
}

#[napi]
impl JsWebrtcServer {
    #[napi(constructor)]
    pub fn new(listen_addr: String, public_addr: String) -> Result<Self> {
        let listen_addr: SocketAddr = listen_addr.parse().map_err(|e: AddrParseError| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
        })?;
        let public_addr: SocketAddr = public_addr.parse().map_err(|e: AddrParseError| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
        })?;

        let inner = webrtc_unreliable_impl::tokio::new_server(listen_addr, public_addr)?;
        let session = inner.session_endpoint();
        Ok(Self { inner, session })
    }

    pub async fn accept_connection(&mut self, sdp_descriptor: Buffer) -> Result<String> {
        use webrtc_unreliable_impl::SessionError;

        let sdp_descriptor = futures_util::stream::once(async move { Ok(sdp_descriptor) });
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

    pub async fn start(&mut self) -> Result<()> {
        let mut message_buf = Vec::new();
        loop {
            let received = match self.inner.recv().await {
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

            if let Some((message_type, remote_addr)) = received {
                if let Err(err) = self.inner
                    .send(&message_buf, message_type, &remote_addr)
                    .await
                {
                    log::warn!("could not send message to {}: {:?}", remote_addr, err);
                }
            }
        }
    }
}
