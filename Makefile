CC = gcc
CFLAGS = -pthread
TARGET = market
SRC = 820210330_market_sim.c

all: $(TARGET)

$(TARGET): $(SRC)
	$(CC) $(CFLAGS) -o $(TARGET) $(SRC)

run: $(TARGET)
	./$(TARGET)

clean:
	rm -f $(TARGET) log.txt
