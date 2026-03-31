use std::time::Duration;

fn main() {
    trpl::block_on(async {
        let (tx1, mut rx) = trpl::channel();
        let tx2 = tx1.clone();

        let msgs = vec![
            String::from("hi"),
            String::from("from"),
            String::from("the"),
            String::from("future"),
        ];
        let tx1_fut = send(msgs, tx1).await;

        let msgs = vec![
            String::from("more"),
            String::from("messages"),
            String::from("to"),
            String::from("you"),
        ];
        let tx2_fut = send(msgs, tx2).await;

        let rx_fut = async {
            while let Some(msg) = rx.recv().await {
                println!("[INFO] received '{msg}'");
            }
        };

        trpl::join!(tx1_fut, tx2_fut, rx_fut);
    })
}

async fn send(msgs: Vec<String>, tx: trpl::Sender<String>) -> impl Future<Output = ()> {
    let tx1_fut = async move {
        for msg in msgs {
            println!("[INFO] sent '{msg}'");
            tx.send(msg).expect("message should be sent");
            trpl::sleep(Duration::from_millis(500)).await;
        }
    };

    tx1_fut
}
