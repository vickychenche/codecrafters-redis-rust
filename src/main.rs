use resp::Value;
use tokio::net::{TcpListener, TcpStream};
use anyhow::Result;
use std::sync::{Arc, Mutex};
use std::collections::HashMap;

mod resp;

type Db = Arc<Mutex<HashMap<String, String>>>;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
    let db = Arc::new(Mutex::new(HashMap::<String,String>::new()));
    
    loop {
        let stream = listener.accept().await;
        let db = Arc::clone(&db);

        match stream {
            Ok((stream, _)) => {
                println!("accepted new connection");

                tokio::spawn(async move {
                    handle_conn(stream, db).await
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

// *2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n

async fn handle_conn(stream: TcpStream, db: Db) {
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
                "set"  => set(&db, &args).unwrap(),
                "get"  => get(&db, &args).unwrap(),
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

fn unpack_bulk_str(value: Value) -> Result<String> {
    match value {
        Value::BulkString(s) => Ok(s),
        _ => Err(anyhow::anyhow!("Expected command to be a bulk string"))
    }
}

fn set(db: &Db, args: &[Value]) -> Result<Value> {
    if args.len() != 2 {
        return Ok(Value::Error(
            "ERR wrong number of arguments for 'set' command".to_string(),
        ));
    }
    let key = unpack_bulk_str(args[0].clone())?;
    let value = unpack_bulk_str(args[1].clone())?;
    db.lock().unwrap().insert(key,value);
    Ok(Value::SimpleString("OK".to_string()))
}

fn get(db: &Db, args: &[Value]) -> Result<Value> {
    let key = unpack_bulk_str(args[0].clone())?;
    let db = db.lock().unwrap();

    match db.get(&key) {
        Some(value) => Ok(Value::BulkString(value.clone())),
        None => Ok(Value::BulkString("-1".to_string())),
    }
}