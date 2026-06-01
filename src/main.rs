use simple_chat::app::ChatApp;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let addr = "0.0.0.0:8686";
    let listener = TcpListener::bind(addr).await?;
    println!("chat server listen on: {}", addr);

    let chat_app = ChatApp::new(1000);

    loop {
        let (mut stream, remote) = listener.accept().await?;

        println!("handle stream for client: {remote}");

        let mut app_clone = chat_app.clone();
        tokio::spawn(async move {
            match app_clone
                .handle_stream(&mut stream, &remote.to_string())
                .await
            {
                Ok(_) => {}
                Err(e) => {
                    eprintln!("handle stream error: {}", e)
                }
            }
        });
    }
}
