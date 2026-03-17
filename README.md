# Multithreaded Online Market Simulator

A C program that simulates a busy online marketplace — multiple customers browsing, reserving stock, and paying at the same time. The fun part is making sure none of them step on each other's toes.

## What it does

- Multiple customer threads run concurrently, each trying to reserve and purchase products
- Stock is shared between all threads, so race conditions are a real concern
- Uses **mutexes** and **condition variables** to keep everything thread-safe
- Implements retry logic and timeouts so customers don't wait forever
- Logs every action to `log.txt` so you can trace exactly what happened and when

## Tech

- C (POSIX threads — `pthreads`)
- Makefile build system
- Tested on Ubuntu 22.04 (WSL)

## How to run

```bash
# Build
make

# Run
make run

# Clean build files and logs
make clean

# Check the logs after running
cat log.txt
```

## Notes

- Make sure `input.txt` is in the same directory before running — it defines the simulation parameters (number of customers, products, stock levels, etc.)
- This was a homework project for my Computer Operating Systems course at Istanbul Technical University.
