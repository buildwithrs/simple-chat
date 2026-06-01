use futures::{SinkExt, StreamExt};
use simple_chat::event::{encode_join, encode_leave, encode_send_msg};
use tokio::{io, net::TcpStream};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let addr = "0.0.0.0:8686";
    let stream = TcpStream::connect(addr).await?;
    let (reader, writer) = io::split(stream);
    let (read_codec, writer_codec) = (
        LengthDelimitedCodec::default(),
        LengthDelimitedCodec::default(),
    );

    let mut framed_read = FramedRead::new(reader, read_codec);
    let mut framed_write = FramedWrite::new(writer, writer_codec);

    let _ = framed_write.send(encode_join("chat1")).await;
    let _ = framed_write.send(encode_leave("chat1")).await;
    let _ = framed_write
        .send(encode_send_msg("chat1", b"Hello".as_slice()))
        .await;

    loop {
        while let Some(data) = framed_read.next().await {
            match data {
                Ok(d) => {
                    println!("received data from chat server: {:?}", d);
                }
                Err(e) => {
                    eprintln!("can not read data: {}", e.to_string());
                    break;
                }
            }
        }
    }
}
