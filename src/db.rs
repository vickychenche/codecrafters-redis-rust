use crate::resp::Value;
use anyhow::Result;
use std::sync::{Arc, Mutex};
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use crate::unpack_bulk_str;

pub struct Entry{
    pub value: String,
    pub expires_at: Option<Instant>,
}
pub type Db = Arc<Mutex<HashMap<String, Entry>>>;
pub type List = Arc<Mutex<HashMap<String, Vec<String>>>>;
pub type Waiters = Arc<Mutex<HashMap<String, VecDeque<std::sync::mpsc::Sender<String>>>>>;

pub fn set(db: &Db, args: &[Value]) -> Result<Value> {
    let key = unpack_bulk_str(args[0].clone())?;
    let value = unpack_bulk_str(args[1].clone())?;

    let expires_at = if args.len() == 4 {
        let unit = unpack_bulk_str(args[2].clone())?.to_lowercase();
        let n: u64 = unpack_bulk_str(args[3].clone())?.parse().unwrap();
        let duration =  match unit.as_str() {
            "ex" => Duration::from_secs(n),
            "px" => Duration::from_millis(n),
            _ => return Ok(Value::Error("ERR syntax error".to_string())),
        };
        Some(Instant::now() + duration)
    } else {
        None
    };

    db.lock().unwrap().insert(key,Entry {value, expires_at});
    Ok(Value::SimpleString("OK".to_string()))
}

pub fn get(db: &Db, args: &[Value]) -> Result<Value> {
    if args.len() != 1 {
        return Ok(Value::Error(
            "ERR wrong number of arguments for 'get' command".to_string(),
        ));
    }
    let key = unpack_bulk_str(args[0].clone())?;
    let mut db = db.lock().unwrap();

    if let Some(entry) = db.get(&key) {
        if let Some(deadline) = entry.expires_at {
            if Instant::now() >= deadline {
                db.remove(&key);
                return Ok(Value::Null);
            };
        }
    }
    match db.get(&key) {
        Some(entry) => Ok(Value::BulkString(entry.value.clone())),
        None => Ok(Value::Null),
    }
}

pub fn rpush(list: &List, waiters: &Waiters, args: &[Value]) -> Result<Value> {
    let key = unpack_bulk_str(args[0].clone())?;
    let mut new_elements = Vec::new();
    for arg in &args[1..] {
        new_elements.push(unpack_bulk_str(arg.clone())?);
    }

    let len = {
        let mut list = list.lock().unwrap();
        match list.get_mut(&key) {
            Some(elements) => {
                elements.extend(new_elements);
                elements.len() as i64
            }
            None => {
                let len = new_elements.len() as i64;
                list.insert(key.clone(), new_elements);
                len
            }
        }
    };

    if let Some(tx) = waiters.lock().unwrap().get_mut(&key).and_then(|q| q.pop_front()) {
        let value = list.lock().unwrap().get_mut(&key).unwrap().remove(0);
        let _ = tx.send(value);
    }

    Ok(Value::Integer(len))
}

pub fn lrange(list: &List, args: &[Value]) -> Result<Value> {
    let key = unpack_bulk_str(args[0].clone())?;
    let mut start: i64 = unpack_bulk_str(args[1].clone())?.parse().unwrap();
    let mut end: i64 = unpack_bulk_str(args[2].clone())?.parse().unwrap();

    let list = list.lock().unwrap();
    let Some(elements) = list.get(&key) else {
        return Ok(Value::Array(vec![]));
    };

    let len = elements.len() as i64;
    if start < 0 { start = len + start}
    if start < 0 { start = 0 }
    if end < 0 { end = len + end}
    if end >= len { end = len - 1}
    if start >= len || start > end {
        return Ok(Value::Array(vec![]));
    }

    let values: Vec<Value> = elements[start as usize..=end as usize]
        .iter()
        .map(|s| Value::BulkString(s.clone()))
        .collect();
    Ok(Value::Array(values))
}

pub fn lpush(list: &List, waiters: &Waiters, args:&[Value]) -> Result<Value> {
    let key = unpack_bulk_str(args[0].clone())?;
    let mut new_elements = Vec::new();
    for arg in &args[1..] {
        new_elements.push(unpack_bulk_str(arg.clone())?);
    }
    new_elements.reverse();

    let len = {
        let mut list = list.lock().unwrap();
        match list.get_mut(&key){
            Some(elements) => {
                elements.splice(0..0, new_elements);
                elements.len() as i64
            }
            None => {
                let len = new_elements.len() as i64;
                list.insert(key.clone(), new_elements);
                len
            }
        }
    };
    

    if let Some(tx) = waiters.lock().unwrap().get_mut(&key).and_then(|q| q.pop_front()) {
        let value = list.lock().unwrap().get_mut(&key).unwrap().remove(0);
        let _ = tx.send(value);
    }

    Ok(Value::Integer(len))
}

pub fn llen(list: &List, args:&[Value]) -> Result<Value> {
    let key = unpack_bulk_str(args[0].clone())?;
    let list = list.lock().unwrap();

    match list.get(&key) {
        Some(elements) => {
            Ok(Value::Integer(elements.len() as i64))
        }
        None => {
            Ok(Value::Integer(0))
        }
    }
}

pub fn lpop(list: &List, args:&[Value]) -> Result<Value> {
    let key = unpack_bulk_str(args[0].clone())?;
    let mut list = list.lock().unwrap();

    let count = if args.len() >= 2 {
        unpack_bulk_str(args[1].clone())?.parse::<usize>().unwrap()
    } else {
        1
    };

    match list.get_mut(&key) {
        Some(elements) => {
            if elements.is_empty() {
                return Ok(Value::Null);
            }
            let take = count.min(elements.len());
            let mut popped: Vec<Value> = elements.drain(0..take)
                .into_iter()
                .map(Value::BulkString)
                .collect();
            if args.len() >= 2 {
                Ok(Value::Array(popped))
            } else{
                Ok(popped.remove(0))
            }
        }
        None => {
            Ok(Value::Null)
        }
    }
    
}

pub async fn blpop(list: &List, waiters: &Waiters, args:&[Value]) -> Result<Value> {
    let key = unpack_bulk_str(args[0].clone())?;
    let timeout: f64 = unpack_bulk_str(args[1].clone())?.parse().unwrap();
    let rx = {
        let mut list = list.lock().unwrap();
        if let Some(elements) = list.get_mut(&key) {
            if !elements.is_empty() {
                return Ok(Value::Array(vec![
                    Value::BulkString(key),
                    Value::BulkString(elements.remove(0)),
                ]));
            }
        }

        let (tx, rx) = std::sync::mpsc::channel();
        waiters.lock().unwrap().entry(key.clone()).or_default().push_back(tx);
        rx
    };

    let result = tokio::task::spawn_blocking(move || {
        if timeout == 0.0 {
            rx.recv().ok()
        } else {
            rx.recv_timeout(Duration::from_secs_f64(timeout)).ok()
        }
    })
    .await
    .unwrap();
    match result {
        Some(value) => Ok(Value::Array(vec![
            Value::BulkString(key),
            Value::BulkString(value),
        ])),
        None => Ok(Value::NullArray),
    }
}