package main

import (
    "fmt"
    "sync"
)

func main() {
    var mu sync.Mutex
    shared := 0

    for i := 0; i < 5; i++ {
        go func(id int) {
            mu.Lock()
            fmt.Printf("Goroutine %d entering critical section\n", id)
            shared++
            fmt.Printf("Goroutine %d leaving critical section\n", id)
            mu.Unlock()
        }(i)
    }
    fmt.Scanln()
    fmt.Println("Final shared value:", shared)
}