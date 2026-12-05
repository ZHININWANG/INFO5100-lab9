## Files
- bank.go: complete source code
- screenshot1_race.png: race condition (incorrect balance)
- screenshot2_mutex.png: goroutines with mutex (correct balance)
- screenshot3_channel.png: channel results

## Observation
Without a Mutex, multiple goroutines read the same balance and write back their own results, overwriting each other's updates, so the final balance was wrong (3000 instead of 1600). With a Mutex, only one goroutine can modify the balance at a time, so the final balance was always correct (1600). The channel version sends all transactions to a single processor goroutine, which updates the customer and bank balances safely (customer=1600, bank=400).
