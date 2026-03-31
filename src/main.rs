use std::time::Duration;

struct Message {
    content: String,
    metadata: MetaData,
}

struct MetaData {
    tx_id: Option<u16>,
}

fn main() {
    trpl::block_on(async {
        let (tx1, rx) = trpl::channel();
        let tx2 = tx1.clone();

        let contents = vec!["hi", "from", "the", "future"];
        let sender1 = send(contents, tx1, Some(1)).await;

        let contents = vec!["more", "messages", "to", "you"];
        let sender2 = send(contents, tx2, Some(2)).await;

        let receiver = receive(rx).await;

        trpl::join!(sender1, sender2, receiver);
    })
}

/// Receives messages from the provided channel receiver and prints their content along with associated metadata.
///
/// # Arguments
///
/// * `rx` - The channel receiver from which messages will be received.
///
/// # Returns
///
/// An asynchronous future that completes when the receiver has processed all incoming messages.
async fn receive(mut rx: trpl::Receiver<Message>) -> impl Future<Output = ()> {
    let receiver = async move {
        while let Some(msg) = rx.recv().await {
            let task_descr = if let Some(tx_id) = msg.metadata.tx_id {
                format!("task {}", tx_id)
            } else {
                "unknown task".to_string()
            };

            println!("[INFO] received '{}' from {}", msg.content, task_descr);
        }
    };

    receiver
}

/// Sends a series of messages through the provided channel sender, with a delay between each message.
///
/// # Arguments
///
/// * `contents` - A vector of string slices representing the messages to be sent.
/// * `tx` - The channel sender through which the messages will be sent.
/// * `tx_id` - An optional identifier for the transaction, used for logging purposes.
///
/// # Returns
///
/// An asynchronous future that completes when all messages have been sent.
///
/// # Panics
///
/// Panics if sending a message fails, which should not happen under normal circumstances.
async fn send(
    contents: Vec<&str>,
    tx: trpl::Sender<Message>,
    tx_id: Option<u16>,
) -> impl Future<Output = ()> {
    let msgs: Vec<Message> = contents
        .into_iter()
        .map(|msg| Message {
            content: msg.to_string(),
            metadata: MetaData { tx_id: tx_id },
        })
        .collect();

    let sender = async move {
        for msg in msgs {
            let task_descr = if let Some(tx_id) = msg.metadata.tx_id {
                format!("task {}", tx_id)
            } else {
                "unknown task".to_string()
            };
            println!("[INFO] sending '{}' from {}", msg.content, task_descr);

            tx.send(msg).expect("message should be sent");
            trpl::sleep(Duration::from_millis(500)).await;
        }
    };

    sender
}
