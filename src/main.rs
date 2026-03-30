use std::time::Duration;

fn main() {
    trpl::block_on(async {
        let (tx1, mut rx) = trpl::channel();
        let tx2 = tx1.clone();

        let tx1_fut = async move {
            let msgs = vec![
                String::from("hi"),
                String::from("from"),
                String::from("the"),
                String::from("future"),
            ];

            for msg in msgs {
                println!("[INFO] sent '{msg}' from task 1");
                tx1.send(msg).expect("message should be sent");
                trpl::sleep(Duration::from_millis(500)).await;
            }
        };

        let tx2_fut = async move {
            let msgs = vec![
                String::from("more"),
                String::from("messages"),
                String::from("to"),
                String::from("you"),
            ];

            for msg in msgs {
                println!("[INFO] sent '{msg}' from task 2");
                tx2.send(msg).expect("message should be sent");
                trpl::sleep(Duration::from_millis(1500)).await;
            }
        };

        let rx_fut = async {
            while let Some(msg) = rx.recv().await {
                println!("[INFO] received '{msg}'");
            }
        };

        trpl::join!(tx1_fut, tx2_fut, rx_fut);
    })
}
