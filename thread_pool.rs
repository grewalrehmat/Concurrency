use std::sync::{Mutex,Arc,mpsc};
use std::collections::VecDeque;
use std::thread::JoinHandle;
use std::thread;

type Job = Box<dyn FnOnce()+ Send + 'static>;
struct Worker{
    id: usize,
    th: JoinHandle<()>,
}

struct Thread{
    threads: Vec<Worker>,
    sx: mpsc::Sender<Job>,
    rx: Arc<Mutex<mpsc::Receiver<Job>>>,
}

impl Thread{
    fn execute<F>(&self,f : F)
    where 
        F: FnOnce()+ Send + 'static,
    {
        let j = Box::new(f);
        self.sx.send(j).unwrap();
    }

    fn new(size: usize) -> Thread {
        let (sx, rx) = mpsc::channel::<Job>();
        let rx = Arc::new(Mutex::new(rx));
        let mut workers = Vec::with_capacity(size);

        for id in 0..size{
            let rec = Arc::clone(&rx);
            let handle = thread::spawn(move ||loop{
                let job = rec.lock().unwrap().recv().unwrap();
                job();
            });
            workers.push(Worker{
                id: id,
                th: handle,
            })
        }
        Thread {
            threads: workers,
            sx,
            rx,
        }
    }
}

impl Drop for Thread{
    fn drop(&mut self){
        println!("No job left, Shutting down!!!");
    }
}

fn main() {
    let pool = Thread::new(4);

    pool.execute(|| {
        println!("Hello from job 1");
    });

    pool.execute(|| {
        println!("Hello from job 2");
    });

    pool.execute(|| {
        println!("Hello from job 3");
    });

    std::thread::sleep(std::time::Duration::from_micros(1));
}