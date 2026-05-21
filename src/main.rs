/// lsm-kv-store CLI
///
/// Usage:
///   cargo run -- <data_dir>
///
/// Starts an interactive REPL:
///   PUT <key> <value>
///   GET <key>
///   DELETE <key>
///   FLUSH
///   COMPACT
///   EXIT
use std::env;
use std::io::{self, BufRead, Write};
use std::sync::Arc;

use lsm_kv::DB;

fn main() {
    let dir = env::args().nth(1).unwrap_or_else(|| "./data".to_string());
    println!("Opening LSM-Tree KV store at: {}", dir);

    let db = match DB::open(&dir) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("Failed to open DB: {}", e);
            std::process::exit(1);
        }
    };

    println!("Ready. Commands: PUT <key> <value> | GET <key> | DELETE <key> | FLUSH | COMPACT | EXIT");

    let stdin = io::stdin();
    let mut stdout = io::stdout();

    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => break,
        };
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }

        let parts: Vec<&str> = line.splitn(3, ' ').collect();
        match parts[0].to_uppercase().as_str() {
            "PUT" => {
                if parts.len() < 3 {
                    println!("Usage: PUT <key> <value>");
                    continue;
                }
                match db.put(parts[1], parts[2]) {
                    Ok(_) => println!("OK"),
                    Err(e) => println!("ERROR: {}", e),
                }
            }
            "GET" => {
                if parts.len() < 2 {
                    println!("Usage: GET <key>");
                    continue;
                }
                match db.get(parts[1]) {
                    Ok(v) => println!("{}", String::from_utf8_lossy(&v)),
                    Err(e) => println!("ERROR: {}", e),
                }
            }
            "DELETE" => {
                if parts.len() < 2 {
                    println!("Usage: DELETE <key>");
                    continue;
                }
                match db.delete(parts[1]) {
                    Ok(_) => println!("OK"),
                    Err(e) => println!("ERROR: {}", e),
                }
            }
            "FLUSH" => match db.flush() {
                Ok(_) => println!("Flushed MemTable to SSTable"),
                Err(e) => println!("ERROR: {}", e),
            },
            "COMPACT" => match db.compact() {
                Ok(_) => println!("Compaction complete"),
                Err(e) => println!("ERROR: {}", e),
            },
            "EXIT" | "QUIT" => {
                let _ = db.close();
                println!("Bye.");
                break;
            }
            _ => println!("Unknown command. Try: PUT GET DELETE FLUSH COMPACT EXIT"),
        }

        print!("> ");
        let _ = stdout.flush();
    }
}