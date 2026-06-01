use std::{collections::HashMap, sync::Arc};

use bytes::Bytes;
use futures::StreamExt;
use futures::{Sink, SinkExt};
use tokio::{io, net::TcpStream, sync::RwLock};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};
use uuid::Uuid;

use crate::errors::ChatError;
use crate::event::{Event, Response, decode_event_from_stream, encode_resp};

#[derive(Debug, Clone)]
pub struct Room {
    pub id: Uuid,
    pub name: String,
    pub users: HashMap<String, User>,
}

#[derive(Debug, Clone)]
pub struct User {
    pub id: Uuid,
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct ChatApp {
    pub state: Arc<RwLock<AppState>>,
}

#[derive(Debug, Clone)]
pub struct AppState {
    pub rooms: HashMap<String, Room>,
    pub users: HashMap<String, User>,
}

impl AppState {
    pub fn new(cap: usize) -> Self {
        Self {
            rooms: HashMap::with_capacity(cap),
            users: HashMap::with_capacity(cap),
        }
    }

    pub fn insert_user(&mut self, u: User) {
        self.users.insert(u.id.to_string(), u);
    }

    pub fn insert_room(&mut self, room: Room) {
        self.rooms.insert(room.id.to_string(), room);
    }
}

impl User {
    pub fn new(name: String) -> Self {
        Self {
            id: Uuid::new_v4(),
            name,
        }
    }
}

impl ChatApp {
    pub fn new(cap: usize) -> Self {
        Self {
            state: Arc::new(RwLock::new(AppState::new(cap))),
        }
    }

    async fn new_user(&mut self, u: User) {
        let mut state = self.state.write().await;
        state.insert_user(u);
    }

    async fn new_room(&mut self, room: Room) {
        let mut state = self.state.write().await;
        state.insert_room(room);
    }

    pub async fn handle_stream(
        &mut self,
        stream: &mut TcpStream,
        remote: &str,
    ) -> Result<(), ChatError> {
        let user = User::new(remote.to_string());
        self.new_user(user.clone()).await;

        let (reader, writer) = io::split(stream);
        let (read_codec, writer_codec) = (
            LengthDelimitedCodec::default(),
            LengthDelimitedCodec::default(),
        );

        let mut framed_read = FramedRead::new(reader, read_codec);
        let mut framed_write = FramedWrite::new(writer, writer_codec);

        loop {
            while let Some(data) = framed_read.next().await {
                match data {
                    Ok(d) => {
                        let event = decode_event_from_stream(&d.to_vec())?;
                        println!("read event: {:?} from client", event);
                        let resp = self.handle_event(event, user.clone()).await?;

                        let _ = framed_write.send(resp_to_bytes(resp)).await;
                    }
                    Err(e) => {
                        eprintln!("can not read data: {}", e.to_string());
                        break;
                    }
                }
            }
        }
    }

    async fn handle_event(&mut self, ev: Event, user: User) -> Result<Response, ChatError> {
        match ev {
            Event::Join { room } => self.join(user, room).await,
            Event::Leave { room } => self.leave(user, room).await,
            Event::SendMsg { room, msg } => self.send_msg(user, room, msg).await,
        }
    }

    pub async fn join(&mut self, user: User, room_name: String) -> Result<Response, ChatError> {
        Ok(Response::Resp("OK".to_string()))
    }

    pub async fn leave(&mut self, user: User, room_name: String) -> Result<Response, ChatError> {
        Ok(Response::Resp("OK".to_string()))
    }

    pub async fn send_msg(
        &mut self,
        user: User,
        room_name: String,
        msg: Vec<u8>,
    ) -> Result<Response, ChatError> {
        println!("send msg: {:?} to room: {}", msg, room_name);
        Ok(Response::Resp("OK".to_string()))
    }
}

fn resp_to_bytes(resp: Response) -> Bytes {
    let bs = encode_resp(resp);
    Bytes::from(bs)
}
