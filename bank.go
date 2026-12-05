package main

import (
	"fmt"
	"os"
	"sync"
	"time"
)

const startBalance = 2000

// ---------- Task 3: basic (non-concurrent) functions ----------

var balance = startBalance

// withdraw reduces the balance by amount (NO synchronization - racy on purpose).
func withdraw(amount int, source string) {
	current := balance                  // read
	time.Sleep(time.Millisecond)        // widen the race window
	balance = current - amount          // write
	fmt.Printf("[%s] withdrew %d -> balance now %d\n", source, amount, balance)
}

// deposit increases the balance by amount (NO synchronization - racy on purpose).
func deposit(amount int, source string) {
	current := balance
	time.Sleep(time.Millisecond)
	balance = current + amount
	fmt.Printf("[%s] deposited %d -> balance now %d\n", source, amount, balance)
}

// ---------- Task 6: mutex + waitgroup versions ----------

var mu sync.Mutex

func safeWithdraw(amount int, source string, wg *sync.WaitGroup) {
	defer wg.Done()
	mu.Lock()
	defer mu.Unlock()
	current := balance
	time.Sleep(time.Millisecond)
	balance = current - amount
	fmt.Printf("[%s] withdrew %d -> balance now %d\n", source, amount, balance)
}

func safeDeposit(amount int, source string, wg *sync.WaitGroup) {
	defer wg.Done()
	mu.Lock()
	defer mu.Unlock()
	current := balance
	time.Sleep(time.Millisecond)
	balance = current + amount
	fmt.Printf("[%s] deposited %d -> balance now %d\n", source, amount, balance)
}

// ---------- Task 5: channels (double-entry model) ----------

type Transaction struct {
	Amount     int
	Source     string // ATM, Phone, Online, Salary...
	CustomerID int
	Type       string // "withdraw" or "deposit"
}

func processor(txs <-chan Transaction, done chan<- struct{}, customerBalance, bankBalance *int) {
	for t := range txs {
		if t.Type == "withdraw" {
			*customerBalance -= t.Amount
			*bankBalance += t.Amount
		} else {
			*customerBalance += t.Amount
			*bankBalance -= t.Amount
		}
		fmt.Printf("Confirmed: %-8s %-8s %5d (customer %d) | customer=%d bank=%d\n",
			t.Source, t.Type, t.Amount, t.CustomerID, *customerBalance, *bankBalance)
	}
	done <- struct{}{}
}

func runChannels() {
	customerBalance := startBalance
	bankBalance := 0
	txs := make(chan Transaction)
	done := make(chan struct{})

	go processor(txs, done, &customerBalance, &bankBalance)

	var wg sync.WaitGroup
	send := func(t Transaction) {
		defer wg.Done()
		txs <- t
	}
	list := []Transaction{
		{700, "Phone", 1, "withdraw"},
		{500, "ATM", 1, "withdraw"},
		{200, "Online", 1, "withdraw"},
		{1000, "Salary", 1, "deposit"},
	}
	for _, t := range list {
		wg.Add(1)
		go send(t)
	}
	wg.Wait()
	close(txs)
	<-done

	fmt.Printf("\nFinal: customer=%d bank=%d (expected customer=1600 bank=-1000+1400=400)\n",
		customerBalance, bankBalance)
}

// ---------- runners ----------

func runRace() {
	fmt.Println("=== NO MUTEX (race condition) ===")
	var wg sync.WaitGroup
	run := func(f func()) {
		wg.Add(1)
		go func() { defer wg.Done(); f() }()
	}
	run(func() { withdraw(700, "Phone") })
	run(func() { withdraw(500, "ATM") })
	run(func() { withdraw(200, "Online") })
	run(func() { deposit(1000, "Salary") })
	wg.Wait()
	fmt.Printf("\nFinal balance: %d (expected 1600)\n", balance)
}

func runMutex() {
	fmt.Println("=== WITH MUTEX + WAITGROUP ===")
	var wg sync.WaitGroup
	wg.Add(4)
	go safeWithdraw(700, "Phone", &wg)
	go safeWithdraw(500, "ATM", &wg)
	go safeWithdraw(200, "Online", &wg)
	go safeDeposit(1000, "Salary", &wg)
	wg.Wait()
	fmt.Printf("\nFinal balance: %d (expected 1600)\n", balance)
}

func main() {
	mode := "mutex"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	switch mode {
	case "race":
		runRace()
	case "mutex":
		runMutex()
	case "channel":
		runChannels()
	default:
		fmt.Println("usage: go run bank.go [race|mutex|channel]")
	}
}
