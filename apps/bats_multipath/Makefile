CC      ?= gcc
BATS_DIR ?= ../../../bats
CB_DIR   ?= ../../../buffer-management-module
OUT_DIR  ?= ../../build
BIN      ?= $(OUT_DIR)/bats_multipath
RAW_BIN  ?= $(OUT_DIR)/raw_dscp_xfer
TEL_BIN  ?= $(OUT_DIR)/node_telemetry

SRCS = \
	bats_multipath.c \
	$(BATS_DIR)/field.c \
	$(BATS_DIR)/source.c \
	$(BATS_DIR)/dest.c \
	$(BATS_DIR)/codec.c \
	$(BATS_DIR)/psi_opt.c \
	$(BATS_DIR)/sim.c \
	$(BATS_DIR)/link.c \
	$(BATS_DIR)/relay.c \
	$(CB_DIR)/src/circular_buffer.c

.PHONY: all clean

all: $(BIN) $(RAW_BIN) $(TEL_BIN)

$(OUT_DIR):
	mkdir -p $(OUT_DIR)

$(BIN): $(SRCS) psi_default.h | $(OUT_DIR)
	$(CC) -std=c11 -Wall -Wextra -O3 -I. -I$(BATS_DIR) -I$(CB_DIR)/include -o $@ $(SRCS) -pthread -lm

$(RAW_BIN): raw_dscp_xfer.c | $(OUT_DIR)
	$(CC) -std=c11 -Wall -Wextra -O3 -o $@ raw_dscp_xfer.c -pthread

$(TEL_BIN): node_telemetry.c | $(OUT_DIR)
	$(CC) -std=c11 -Wall -Wextra -O3 -o $@ node_telemetry.c

clean:
	rm -f $(BIN) $(RAW_BIN) $(TEL_BIN)
