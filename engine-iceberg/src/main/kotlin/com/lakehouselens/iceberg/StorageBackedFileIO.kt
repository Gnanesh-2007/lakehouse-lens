package com.lakehouselens.iceberg

import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.TableStorage
import org.apache.iceberg.io.FileIO
import org.apache.iceberg.io.InputFile
import org.apache.iceberg.io.OutputFile
import org.apache.iceberg.io.SeekableInputStream
import java.io.ByteArrayInputStream
import java.io.EOFException
import kotlin.math.min

/**
 * Hadoop-free, read-only Iceberg [FileIO] backed by [TableStorage] (Local or S3/MinIO/R2)
 * with automatic path rebasing, bounded disk caching, and cooperative cancellation.
 */
class StorageBackedFileIO(
    @field:Transient val storage: TableStorage,
    @field:Transient private val cancellation: CancellationSignal = CancellationSignal.None,
) : FileIO {

    override fun newInputFile(path: String): InputFile =
        StorageInputFile(storage, path, lengthOverride = -1L, cancellation = cancellation)

    override fun newInputFile(path: String, length: Long): InputFile =
        StorageInputFile(storage, path, lengthOverride = length, cancellation = cancellation)

    override fun newOutputFile(path: String): OutputFile {
        throw UnsupportedOperationException("Lakehouse Lens StorageBackedFileIO is strictly read-only: $path")
    }

    override fun deleteFile(path: String) {
        throw UnsupportedOperationException("Lakehouse Lens StorageBackedFileIO is strictly read-only: $path")
    }

    override fun close() {
        // Storage lifecycle is managed by caller
    }

    private class StorageInputFile(
        private val storage: TableStorage,
        private val rawLocation: String,
        private val lengthOverride: Long,
        private val cancellation: CancellationSignal,
    ) : InputFile {

        private val cachedLength: Long by lazy(LazyThreadSafetyMode.NONE) {
            if (lengthOverride >= 0L) lengthOverride else storage.fileSize(rawLocation, cancellation)
        }

        override fun getLength(): Long = cachedLength

        override fun newStream(): SeekableInputStream {
            cancellation.throwIfCancelled()
            val len = cachedLength
            return if (len <= SMALL_BUFFER_THRESHOLD_BYTES) {
                val bytes = storage.readBytes(rawLocation, cancellation)
                ByteArraySeekableInputStream(bytes, cancellation)
            } else {
                RangeSeekableInputStream(storage, rawLocation, len, cancellation)
            }
        }

        override fun location(): String = rawLocation

        override fun exists(): Boolean = storage.exists(rawLocation, cancellation)
    }

    private class ByteArraySeekableInputStream(
        private val data: ByteArray,
        private val cancellation: CancellationSignal,
    ) : SeekableInputStream() {
        private var pos = 0

        override fun getPos(): Long = pos.toLong()

        override fun seek(newPos: Long) {
            if (newPos < 0 || newPos > data.size) {
                throw EOFException("Seek out of bounds: $newPos (size=${data.size})")
            }
            pos = newPos.toInt()
        }

        override fun read(): Int {
            cancellation.throwIfCancelled()
            if (pos >= data.size) return -1
            return data[pos++].toInt() and 0xFF
        }

        override fun read(b: ByteArray, off: Int, len: Int): Int {
            cancellation.throwIfCancelled()
            if (len == 0) return 0
            if (pos >= data.size) return -1
            val n = min(len, data.size - pos)
            System.arraycopy(data, pos, b, off, n)
            pos += n
            return n
        }

        override fun available(): Int = (data.size - pos).coerceAtLeast(0)
    }

    private class RangeSeekableInputStream(
        private val storage: TableStorage,
        private val path: String,
        private val totalLength: Long,
        private val cancellation: CancellationSignal,
    ) : SeekableInputStream() {
        private var pos = 0L

        override fun getPos(): Long = pos

        override fun seek(newPos: Long) {
            if (newPos < 0L || newPos > totalLength) {
                throw EOFException("Seek out of bounds: $newPos (size=$totalLength)")
            }
            pos = newPos
        }

        override fun read(): Int {
            val single = ByteArray(1)
            val n = read(single, 0, 1)
            return if (n <= 0) -1 else single[0].toInt() and 0xFF
        }

        override fun read(b: ByteArray, off: Int, len: Int): Int {
            cancellation.throwIfCancelled()
            if (len == 0) return 0
            if (pos >= totalLength) return -1
            val toRead = min(len.toLong(), totalLength - pos).toInt()
            val chunk = storage.readRange(path, pos, toRead, cancellation)
            if (chunk.isEmpty()) return -1
            System.arraycopy(chunk, 0, b, off, chunk.size)
            pos += chunk.size
            return chunk.size
        }
    }

    companion object {
        private const val SMALL_BUFFER_THRESHOLD_BYTES: Long = 16L * 1024L * 1024L
    }
}
