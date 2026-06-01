use bytes::Bytes;

use crate::errors::ChatError;

#[derive(Debug, Clone)]
pub enum Event {
    Join { room: String },
    Leave { room: String },
    SendMsg { room: String, msg: Vec<u8> },
}

#[derive(Debug, Clone)]
pub enum Response {
    Resp(String), // 0
    Err(String),  // 1
    Msg(String),  // 2
}

// the event format(use Length Codec):
// <size><cmd><args...>\nbody
// join: <size>Join Room1\n
// leave: <size>leave Room1\n
// sendmsg: <size>sendmsg Room1\n<msg_body>
// the bs should have read the size, we only to read the real data.
pub fn decode_event_from_stream(bs: &[u8]) -> Result<Event, ChatError> {
    let parts: Vec<&[u8]> = bs.split(|b| *b == b'\n').collect(); // get <cmd><args...> | body
    if parts.len() < 1 {
        return Err(ChatError::BadEvent("invalid event format".to_string()));
    }

    let cmd_parts: Vec<&[u8]> = parts[0].split(|b| *b == b' ').collect();

    match cmd_parts[0].trim_ascii() {
        b"Join" => {
            if cmd_parts.len() < 2 {
                return Err(ChatError::BadEvent("invalid event format".to_string()));
            }

            let room = bs_to_string(cmd_parts[1])?;
            Ok(Event::Join { room })
        }
        b"Leave" => {
            if cmd_parts.len() < 2 {
                return Err(ChatError::BadEvent("invalid event format".to_string()));
            }

            let room = bs_to_string(cmd_parts[1])?;
            Ok(Event::Leave { room })
        }
        b"SendMsg" => {
            if cmd_parts.len() < 2 {
                return Err(ChatError::BadEvent("invalid event format".to_string()));
            }

            if parts.len() < 2 {
                return Err(ChatError::BadEvent("invalid event format".to_string()));
            }

            let room = bs_to_string(cmd_parts[1])?;
            let msg = parts[1].to_vec();
            Ok(Event::SendMsg { room, msg })
        }
        _ => Err(ChatError::BadEvent("unknow event".to_string())),
    }
}

fn bs_to_string(bs: &[u8]) -> Result<String, ChatError> {
    String::from_utf8(bs.to_vec()).map_err(|e| ChatError::BadName(e.to_string()))
}

// encode response
// <resp_type><body>
pub fn encode_resp(resp: Response) -> Vec<u8> {
    let mut buf: Vec<u8> = Vec::new();
    match resp {
        Response::Resp(s) => {
            let t = 0 as u32;
            buf.extend_from_slice(t.to_be_bytes().as_ref());
            buf.extend_from_slice(&s.into_bytes());
            buf
        }

        Response::Err(s) => {
            let t = 1 as u32;
            buf.extend_from_slice(t.to_be_bytes().as_ref());
            buf.extend_from_slice(&s.into_bytes());
            buf
        }

        Response::Msg(s) => {
            let t = 2 as u32;
            buf.extend_from_slice(t.to_be_bytes().as_ref());
            buf.extend_from_slice(&s.into_bytes());
            buf
        }
    }
}

pub fn encode_join(room: &str) -> Bytes {
    Bytes::from(format!("Join {room}\n"))
}

pub fn encode_leave(room: &str) -> Bytes {
    Bytes::from(format!("Leave {room}\n"))
}

pub fn encode_send_msg(room: &str, msg: &[u8]) -> Bytes {
    let mut buf = Vec::new();
    let s = format!("SendMsg {room}\n");
    buf.extend_from_slice(&s.as_bytes());
    buf.extend_from_slice(msg);
    Bytes::from(buf)
}
