use std::{collections::HashMap, sync::Arc};

use bytes::Bytes;
use futures::SinkExt;
use futures::StreamExt;
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio::{io, net::TcpStream, sync::RwLock};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};
use uuid::Uuid;

use crate::errors::ChatError;
use crate::event::{Event, Response, decode_event_from_stream, encode_resp};

#[derive(Debug, Clone)]
pub struct Message {
    pub from: Uuid,
    pub to_room: String,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct Room {
    pub id: Uuid,
    pub name: String,
    pub users: HashMap<String, User>,
    pub sender: broadcast::Sender<Message>,
}

impl Room {
    pub fn new(name: &str) -> Self {
        let (tx, _) = broadcast::channel::<Message>(1000);
        Self {
            id: Uuid::new_v4(),
            name: name.to_string(),
            users: HashMap::new(),
            sender: tx,
        }
    }

    pub fn contains_user(&self, uid: Uuid) -> bool {
        self.users.contains_key(&uid.to_string())
    }

    pub fn add_user(&mut self, u: User) {
        self.users.insert(u.id.to_string(), u);
    }

    pub fn remove_user(&mut self, u: User) {
        self.users.remove_entry(&u.id.to_string());
    }

    pub fn sub_room(&self) -> broadcast::Receiver<Message> {
        self.sender.subscribe()
    }
}

#[derive(Debug, Clone)]
pub struct User {
    pub id: Uuid,
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct ChatApp {
    pub state: Arc<RwLock<AppState>>,
    pub msg_sender: broadcast::Sender<Message>,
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

    pub fn add_user_to_room(&mut self, name: &str, user: User) -> &Room {
        let room = self
            .rooms
            .entry(name.to_string())
            .or_insert_with(|| Room::new(name));
        room.add_user(user);
        room
    }

    pub fn contains_user(&self, room_name: &str, user_id: Uuid) -> bool {
        self.rooms
            .get(room_name)
            .map(|room| room.contains_user(user_id))
            .unwrap_or(false)
    }

    pub fn leave_room(&mut self, name: &str, user: User) -> bool {
        let room = self.rooms.get_mut(&name.to_string());
        if room.is_none() {
            return false;
        }

        match room {
            Some(r) => r.remove_user(user),
            _ => {}
        }

        true
    }

    pub fn insert_user(&mut self, u: User) {
        self.users.insert(u.id.to_string(), u);
    }

    pub fn insert_room(&mut self, room: Room) {
        self.rooms.insert(room.name.clone(), room);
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
        let (tx, _) = broadcast::channel::<Message>(1000);
        Self {
            state: Arc::new(RwLock::new(AppState::new(cap))),
            msg_sender: tx,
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

        let (user_msg_tx, mut user_msg_rx) = mpsc::channel::<Message>(1000);
        let msg_rx = self.msg_sender.subscribe();
        self.message_pump(user.id, msg_rx, user_msg_tx).await?;

        loop {
            tokio::select! {
                msg = user_msg_rx.recv() => {
                    match msg {
                        Some(msg) => {
                            let _ = framed_write.send(Bytes::from(msg.body)).await;
                        }
                        None => continue,
                    }
                }
                data = framed_read.next() => {
                    match data {
                        Some(Ok(d)) => {
                            let event = decode_event_from_stream(&d.to_vec())?;
                            println!("read event: {:?} from client", event);
                            let resp = self
                                .handle_event(event, user.clone(), self.msg_sender.clone())
                                .await?;

                            let _ = framed_write.send(resp_to_bytes(resp)).await;
                        }
                        Some(Err(e)) => {
                            eprintln!("can not read data: {}", e.to_string());
                            return Ok(());
                        }
                        None => continue,
                    }
                }
            }
        }
    }

    async fn message_pump(
        &self,
        user_id: Uuid,
        mut msg_receiver: broadcast::Receiver<Message>,
        user_msg_sender: mpsc::Sender<Message>,
    ) -> Result<(), ChatError> {
        let state_clone = self.state.clone();
        tokio::spawn(async move {
            loop {
                let msg = match msg_receiver.recv().await {
                    Ok(msg) => msg,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                };

                let exists = {
                    let state = state_clone.read().await;
                    state.contains_user(&msg.to_room, user_id)
                };

                if exists {
                    let _ = user_msg_sender.send(msg).await;
                }
            }
        });

        Ok(())
    }

    async fn handle_event(
        &mut self,
        ev: Event,
        user: User,
        msg_sender: broadcast::Sender<Message>,
    ) -> Result<Response, ChatError> {
        match ev {
            Event::Join { room } => self.join(user, room).await,
            Event::Leave { room } => self.leave(user, room).await,
            Event::SendMsg { room, msg } => self.send_msg(user, room, msg, msg_sender).await,
        }
    }

    pub async fn join(&mut self, user: User, room_name: String) -> Result<Response, ChatError> {
        let mut state = self.state.write().await;
        state.add_user_to_room(&room_name, user);

        Ok(Response::Resp("OK".to_string()))
    }

    pub async fn leave(&mut self, user: User, room_name: String) -> Result<Response, ChatError> {
        let mut state = self.state.write().await;
        match state.leave_room(&room_name, user) {
            true => Ok(Response::Resp("OK".to_string())),
            false => Ok(Response::Err("Room not Exists".to_string())),
        }
    }

    pub async fn send_msg(
        &mut self,
        user: User,
        room_name: String,
        msg: Vec<u8>,
        msg_sender: broadcast::Sender<Message>,
    ) -> Result<Response, ChatError> {
        println!("send msg: {:?} to room: {}", msg, room_name);
        msg_sender
            .send(Message {
                from: user.id,
                to_room: room_name,
                body: msg,
            })
            .map_err(|e| ChatError::SendMessageError(e.to_string()))?;

        Ok(Response::Resp("OK".to_string()))
    }
}

fn resp_to_bytes(resp: Response) -> Bytes {
    let bs = encode_resp(resp);
    Bytes::from(bs)
}
