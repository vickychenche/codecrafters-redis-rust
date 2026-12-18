use resp::Value;
use tokio::net::{TcpListener, TcpStream};
use anyhow::Result;
use std::sync::{Arc, Mutex};
use std::collections::{HashMap, VecDeque};

mod resp;
mod db;

use db::{Db, Entry, List, Waiters};

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
    let db = Arc::new(Mutex::new(HashMap::<String,Entry>::new()));
    let list = Arc::new(Mutex::new(HashMap::<String, Vec<String>>::new()));
    let waiters = Arc::new(Mutex::new(HashMap::<String, VecDeque<std::sync::mpsc::Sender<String>>>::new()));
    
    loop {
        let stream = listener.accept().await;
        let db = Arc::clone(&db);
        let list = Arc::clone(&list);
        let waiters = Arc::clone(&waiters);

        match stream {
            Ok((stream, _)) => {
                println!("accepted new connection");

                tokio::spawn(async move {
                    handle_conn(stream, db, list, waiters).await
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}


async fn handle_conn(stream: TcpStream, db: Db, list: List, waiters: Waiters) {
    let mut handler = resp::RespHandler::new(stream);

    println!("Starting read loop");

    loop {
        let value = handler.read_value().await.unwrap();

        println!("Got value {:?}", value);
        
        let response = if let Some(v) = value {
            let (command, args) = extract_command(v).unwrap();
            match command.to_lowercase().as_str() {
                "ping" => Value::SimpleString("PONG".to_string()),
                "echo" => args.first().unwrap().clone(),
                "set"  => db::set(&db, &args).unwrap(),
                "get"  => db::get(&db, &args).unwrap(),
                "rpush" => db::rpush(&list, &waiters, &args).unwrap(),
                "lrange" => db::lrange(&list, &args).unwrap(),
                "lpush" => db::lpush(&list, &waiters, &args).unwrap(),
                "llen" => db::llen(&list, &args).unwrap(),
                "lpop" => db::lpop(&list, &args).unwrap(),
                "blpop" => db::blpop(&list, &waiters, &args).await.unwrap(),
                c => panic!("Cannot handle command {}", c),
            }
        } else {
            break;
        };

        println!("Sending value {:?}", response);

        handler.write_value(response).await.unwrap();
    }
}

fn extract_command(value: Value) -> Result<(String, Vec<Value>)> {
    match value {
        Value::Array(a) => {
            Ok((
                unpack_bulk_str(a.first().unwrap().clone())?,
                a.into_iter().skip(1).collect(),
            ))
        },
        _ => Err(anyhow::anyhow!("Unexpected command format")),
    }
}

pub(crate) fn unpack_bulk_str(value: Value) -> Result<String> {
    match value {
        Value::BulkString(s) => Ok(s),
        _ => Err(anyhow::anyhow!("Expected command to be a bulk string"))
    }
}
