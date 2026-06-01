use anyhow::bail;
use futures::{SinkExt, StreamExt};
use simple_chat::event::{encode_join, encode_leave, encode_send_msg};
use tokio::{
    io::{self, AsyncBufReadExt, BufReader},
    net::TcpStream,
};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let room = std::env::args().nth(1).unwrap_or_default();
    if room.is_empty() {
        bail!("usage: client <room>");
    }

    let addr = "0.0.0.0:8686";
    let stream = TcpStream::connect(addr).await?;
    let (reader, writer) = io::split(stream);
    let (read_codec, writer_codec) = (
        LengthDelimitedCodec::default(),
        LengthDelimitedCodec::default(),
    );

    let mut framed_read = FramedRead::new(reader, read_codec);
    let mut framed_write = FramedWrite::new(writer, writer_codec);

    framed_write.send(encode_join(&room)).await?;

    tokio::spawn(async move {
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
    });

    let stdin = BufReader::new(io::stdin());
    let mut lines = stdin.lines();
    println!("joined room: {}", room);
    println!("type message and press Enter to send, Ctrl+D to quit");

    while let Some(line) = lines.next_line().await? {
        if line.is_empty() {
            continue;
        }

        framed_write
            .send(encode_send_msg(&room, line.as_bytes()))
            .await?;
    }

    framed_write.send(encode_leave(&room)).await?;
    Ok(())
}
