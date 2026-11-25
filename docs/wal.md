# WAL version 1

All numbers are unsigned little-endian. CRC values use IEEE CRC-32.

- The 16-byte file header contains the 8-byte signature `BATSILL1`, a u32 version value of 1 and a u32 CRC of those 12 bytes.
- The 32-byte group header contains `BSG1`, a u64 group number, u64 first sequence, u32 transaction count, u32 payload byte count and u32 CRC of its first 28 bytes.
- The payload stores transactions in sequence order. Each begins with a u8 ticket byte count, u8 tier (ordinary 0, rush 1), u16 operation count, a zero reserved byte and ticket bytes. Each operation begins with an opcode (delete 0, put 1), u16 key byte count, u32 value byte count and key bytes. A put contains its value bytes, and a delete has a zero value length.
- The 24-byte group trailer contains `BSE1`, a u32 payload CRC, u64 group number, u32 total frame byte count and a u32 CRC of its first 20 bytes.

The first group and first sequence are both 1. Sequence numbers are implicit within each group, and its final sequence is its published watermark. The next group begins at the immediate next sequence. The WAL checksum protects against accidental corruption. Store operators should preserve the entire WAL when investigating a corrupt complete frame.
