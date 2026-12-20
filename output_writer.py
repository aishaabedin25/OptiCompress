class OrderedOutputWriter:
    """
    Writes compressed chunks in their original order,
    even when worker threads finish out of order.
    """

    def __init__(self, output_file):
        self.output_file = output_file
        self.next_index = 0
        self.pending_chunks = {}
        self.bytes_written = 0

    def submit(self, chunk_index, compressed_data):
        if (
            chunk_index < self.next_index
            or chunk_index in self.pending_chunks
        ):
            raise ValueError(
                f"Duplicate chunk index: {chunk_index}"
            )

        self.pending_chunks[chunk_index] = compressed_data

        written_count = 0

        while self.next_index in self.pending_chunks:
            data = self.pending_chunks[self.next_index]

            self.output_file.write(data)

            del self.pending_chunks[self.next_index]

            self.bytes_written += len(data)
            self.next_index += 1
            written_count += 1

        return written_count

    def finish(self, expected_chunks):
        if (
            self.pending_chunks
            or self.next_index != expected_chunks
        ):
            raise RuntimeError(
                "Output is incomplete: missing chunks."
            )

        self.output_file.flush()

        return self.bytes_written