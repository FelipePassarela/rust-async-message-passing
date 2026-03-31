use std::time::Duration;

struct Message {
    content: String,
    metadata: MetaData,
}

struct MetaData {
    tx_id: u16,
}

fn main() {
    trpl::block_on(async {
        let (tx1, mut rx) = trpl::channel();
        let tx2 = tx1.clone();

        let contents = vec!["hi", "from", "the", "future"];
        let sender1 = send(contents, tx1, 1).await;

        let contents = vec!["more", "messages", "to", "you"];
        let sender2 = send(contents, tx2, 2).await;

        let receiver = async {
            while let Some(msg) = rx.recv().await {
                println!(
                    "[INFO] received '{}' from task {}",
                    msg.content, msg.metadata.tx_id
                );
            }
        };

        trpl::join!(sender1, sender2, receiver);
    })
}

/// Sends a series of messages through the provided channel sender, with a delay between each message.
///
/// # Arguments
///
/// * `contents` - A vector of string slices representing the messages to be sent.
/// * `tx` - The channel sender through which the messages will be sent.
/// * `tx_id` - An identifier for the sender task, used for logging purposes.
///
/// # Panics
///
/// Panics if sending a message fails, which should not happen under normal circumstances.
async fn send(
    contents: Vec<&str>,
    tx: trpl::Sender<Message>,
    tx_id: u16,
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
            println!(
                "[INFO] sending '{}' from task {}",
                msg.content, msg.metadata.tx_id
            );
            tx.send(msg).expect("message should be sent");
            trpl::sleep(Duration::from_millis(500)).await;
        }
    };

    sender
}
