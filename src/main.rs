use std::{
    fs::File,
    io::{BufReader, Read},
    path::PathBuf,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpSocket,
};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    dotenvy::dotenv().ok();
    let env_map = dotenvy::vars().collect::<std::collections::HashMap<_, _>>();

    let default_port = "9999".to_string();
    let port = env_map.get("PORT").unwrap_or(&default_port);

    let addr: std::net::SocketAddr = format!("0.0.0.0:{port}").parse().unwrap();
    let socket = TcpSocket::new_v4().expect("Failed to create socket");
    socket
        .set_reuseaddr(true)
        .expect("Failed to set reuse address");
    socket.bind(addr).expect("Failed to bind to address");

    let listener = socket.listen(2).expect("Failed to listen on address");

    let folder_path = env_map.get("FOLDER_PATH").unwrap();
    let path = PathBuf::from(folder_path);
    println!("Folder path: {}", folder_path);

    while let Ok((mut stream, _)) = listener.accept().await {
        let request = get_request_from_client(&mut stream).await;
        if request.is_empty() {
            continue;
        }
        println!("Request received: '{}'", request);
        let separator = request.chars().next().unwrap();
        let mut request_exclude_files = Vec::new();
        if separator != '*' {
            let request_file_separator = separator.to_string();
            let request_without_separator = request.trim_start_matches(separator);

            request_exclude_files = request_without_separator
                .split(&request_file_separator)
                .collect::<Vec<_>>();
        }

        println!(
            "Folder requested:(except these files: {:?})",
            request_exclude_files
        );

        send_folder(&path, request_exclude_files, &mut stream).await;
    }
}

async fn get_request_from_client(stream: &mut tokio::net::TcpStream) -> String {
    let mut size_buffer = [0; 8];
    let read_result = stream.read_exact(&mut size_buffer).await;
    let request_size = match read_result {
        Ok(_) => u64::from_be_bytes(size_buffer),
        Err(error) => {
            respond_with_error(
                stream,
                &format!(
                    "Err: Failed to read request size from tcp stream: {}",
                    error
                ),
            )
            .await;
            return String::new();
        }
    };
    let mut request = String::new();
    let mut bytes_to_read = request_size as i64;
    println!("Request size: {} bytes", bytes_to_read);
    loop {
        let mut request_buffer = [0; 1024];
        let read_result = stream.read(&mut request_buffer).await;
        let bytes_read = match read_result {
            Ok(request_size) => request_size,
            Err(error) => {
                respond_with_error(
                    stream,
                    &format!("Err: Failed to read from tcp stream: {}", error),
                )
                .await;
                return String::new();
            }
        };
        if bytes_read == 0 {
            break;
        }

        request += String::from_utf8_lossy(&request_buffer[..bytes_read])
            .to_string()
            .as_str();
        bytes_to_read -= bytes_read as i64;
        if bytes_to_read == 0 {
            break;
        }
        if bytes_to_read < 0 {
            respond_with_error(
                stream,
                "Err: Received more bytes than expected for the request",
            )
            .await;
            return String::new();
        }
    }
    return request;
}

fn scan_folder(
    top_path: &PathBuf,
    dir_path: &PathBuf,
    request_exclude_files: &Vec<&str>,
) -> Vec<PathBuf> {
    if top_path == dir_path {
        println!("Scanning folder: {}", dir_path.to_string_lossy());
    }
    let mut file_names = Vec::new();
    let entries = std::fs::read_dir(dir_path).expect("Failed to read directory");
    for entry in entries {
        let entry = entry.expect("Failed to read directory entry");
        if entry.file_type().is_ok() {
            if entry.file_type().unwrap().is_dir() {
                let path = entry.path();
                let mut nested_file_names = scan_folder(top_path, &path, &request_exclude_files);
                file_names.append(&mut nested_file_names);
            } else {
                let relative_path = entry.path().strip_prefix(top_path).unwrap().to_path_buf();
                if !request_exclude_files
                    .contains(&relative_path.to_string_lossy().to_string().as_str())
                {
                    file_names.push(relative_path);
                }
            }
        } else {
            panic!(
                "Err: Failed to get file type for entry: {}",
                entry.path().to_string_lossy()
            );
        }
    }
    if top_path == dir_path {
        println!("{} unsynced files found", file_names.len());
    }
    return file_names;
}

async fn send_folder(
    path: &PathBuf,
    request_exclude_files: Vec<&str>,
    stream: &mut tokio::net::TcpStream,
) {
    let file_names = scan_folder(path, path, &request_exclude_files);

    for file_name in file_names {
        let file = read_file(path, &file_name);
        send_file(file_name.to_string_lossy().to_string(), file, stream).await;
        println!("File sent: {}\n", file_name.to_string_lossy());
    }
    // Indicate that all files have been sent by sending an empty chunk
    let _ = stream.write_all(&[]).await;
}

// 1. sends file name size(u64)
// 2. sends file name (size * bytes)
// 3. sends chunk amount(u64)
// 4. sends file (chunk amount * 1024 bytes) in 1024 byte chunks until the end of the file is reached
async fn send_file(
    file_name: String,
    mut file: BufReader<File>,
    stream: &mut tokio::net::TcpStream,
) {
    println!("Sending file: {}", file_name);
    let file_name_size = file_name.len() as u64;
    println!("File name size: {} bytes", file_name_size);
    let err = stream.write_all(&file_name_size.to_be_bytes()).await;
    if let Err(error) = err {
        let _ = stream.write_all(&[]).await;
        println!("Err: Failed to write to tcp stream: {}", error);
        return;
    }

    let err = stream.write_all(file_name.as_bytes()).await;
    if let Err(error) = err {
        let _ = stream.write_all(&[]).await;
        println!("Err: Failed to write to tcp stream: {}", error);
        return;
    }

    let file_size = if file.get_ref().metadata().is_ok() {
        file.get_ref().metadata().unwrap().len()
    } else {
        respond_with_error(stream, "Err: Failed to get file metadata").await;
        return;
    };
    let chunk_amount = (file_size as f64 / 1024.0).ceil() as u64;
    println!(
        "File size: {} bytes, Chunk amount: {}",
        file_size, chunk_amount
    );

    let err = stream.write_all(&file_size.to_be_bytes()).await;
    if let Err(error) = err {
        let _ = stream.write_all(&[]).await;
        println!("Err: Failed to write to tcp stream: {}", error);
        return;
    }

    loop {
        let mut chunk = [0; 1024];
        let bytes_read = file.read(&mut chunk).expect("Failed to read from file");
        if bytes_read == 0 {
            break;
        }
        let res = stream.write_all(&chunk[..bytes_read]).await;
        if let Err(error) = res {
            let _ = stream.write_all(&[]).await;
            println!("Err: Failed to write to tcp stream: {}", error);
            break;
        }
    }
}

fn read_file(path: &PathBuf, file_path: &PathBuf) -> BufReader<File> {
    let file_path = path.join(file_path);
    println!("Reading file: {}", file_path.to_string_lossy());
    let in_file = File::open(file_path).unwrap();
    let buffer = BufReader::new(in_file);
    return buffer;
}

async fn respond_with_error(stream: &mut tokio::net::TcpStream, error: &str) {
    let _ = stream.write_all(error.as_bytes()).await;
    let _ = stream.write_all(&[]).await;
    println!("Err: {}", error);
}
