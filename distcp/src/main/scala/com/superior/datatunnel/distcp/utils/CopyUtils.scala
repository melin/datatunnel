package com.superior.datatunnel.distcp.utils

import com.superior.datatunnel.api.model.DistCpOption

import java.io.FileNotFoundException
import java.net.URI
import com.superior.datatunnel.distcp.objects._
import org.apache.hadoop.fs._
import org.apache.hadoop.io.IOUtils
import org.apache.spark.internal.Logging

import scala.util.{Failure, Success, Try}

object CopyUtils extends Logging {

  /** Handle the copy of a file/folder
    *
    * @param sourceFS
    *   Source FileSystem object
    * @param destFS
    *   Destination FileSystem object
    * @param definition
    *   Definition of the copy
    * @param options
    *   SparkDistCP options
    * @param taskAttemptID
    *   Spark task attempt ID (used to create a unique temporary file)
    */
  def handleCopy(
      sourceFS: FileSystem,
      destFS: FileSystem,
      definition: SingleCopyDefinition,
      options: DistCpOption,
      taskAttemptID: Long
  ): DistCPResult = {

    val r = {
      if (definition.source.isDirectory) {
        CopyUtils.createDirectory(destFS, definition, options)
      } else if (definition.source.isFile) {
        CopyUtils.copyFile(sourceFS, destFS, definition, options, taskAttemptID)
      } else
        throw new UnsupportedOperationException(
          s"Given file is neither file nor directory. Copy unsupported: ${definition.source.getPath}"
        )
    }

    logInfo(r.getMessage)
    r
  }

  /** Handle the delete of a file/folder
    *
    * @param fs
    *   FileSystem to delete the file from
    * @param uri
    *   URI of file/path
    * @param options
    *   DistCP options
    */
  def handleDelete(
      fs: FileSystem,
      uri: URI,
      options: DistCpOption
  ): DeleteResult = {

    val path = new Path(uri)

    val r = deleteFile(fs, path, options)
    logInfo(r.getMessage)
    r

  }

  /** Internal delete function
    */
  private[utils] def deleteFile(
      fs: FileSystem,
      path: Path,
      options: DistCpOption
  ): DeleteResult = {
    if (!fs.exists(path)) {
      DeleteResult(path.toUri, DeleteActionResult.SkippedDoesNotExists)
    } else if (options.isDryRun) {
      DeleteResult(path.toUri, DeleteActionResult.SkippedDryRun)
    } else {
      Try(fs.delete(path, true)) match {
        case Success(true) =>
          DeleteResult(path.toUri, DeleteActionResult.Deleted)
        case Success(false) if !fs.exists(path) =>
          DeleteResult(path.toUri, DeleteActionResult.SkippedDoesNotExists)
        case Success(false) if options.isIgnoreErrors =>
          DeleteResult(
            path.toUri,
            DeleteActionResult.Failed(
              new RuntimeException(s"Failed to delete directory [$path].")
            )
          )
        case Success(false) =>
          throw new RuntimeException(s"Failed to delete directory [$path].")
        case Failure(e) if options.isIgnoreErrors =>
          DeleteResult(path.toUri, DeleteActionResult.Failed(e))
        case Failure(e) => throw e
      }
    }
  }

  /** Internal create directory function
    */
  private[utils] def createDirectory(
      destFS: FileSystem,
      definition: SingleCopyDefinition,
      options: DistCpOption
  ): DirectoryCopyResult = {
    val destPath = new Path(definition.destination)
    if (destFS.exists(destPath)) {
      DirectoryCopyResult(
        definition.source.getPath.toUri,
        definition.destination,
        CopyActionResult.SkippedAlreadyExists
      )
    } else if (options.isDryRun) {
      DirectoryCopyResult(
        definition.source.getPath.toUri,
        definition.destination,
        CopyActionResult.SkippedDryRun
      )
    } else {
      val result = Try {
        if (destFS.exists(destPath.getParent)) {
          destFS.mkdirs(destPath)
          DirectoryCopyResult(
            definition.source.getPath.toUri,
            definition.destination,
            CopyActionResult.Created
          )
        } else
          throw new FileNotFoundException(
            s"Parent folder [${destPath.getParent}] does not exist."
          )
      }
        .recover { case _: FileAlreadyExistsException =>
          DirectoryCopyResult(
            definition.source.getPath.toUri,
            definition.destination,
            CopyActionResult.SkippedAlreadyExists
          )
        }
      result match {
        case Success(v) => v
        case Failure(e) if options.isIgnoreErrors =>
          logError(
            s"Exception whilst creating directory [${definition.destination}]",
            e
          )
          DirectoryCopyResult(
            definition.source.getPath.toUri,
            definition.destination,
            CopyActionResult.Failed(e)
          )
        case Failure(e) =>
          throw e
      }
    }
  }

  /** Internal copy file function
    */
  private[utils] def copyFile(
      sourceFS: FileSystem,
      destFS: FileSystem,
      definition: SingleCopyDefinition,
      options: DistCpOption,
      taskAttemptID: Long
  ): FileCopyResult = {
    val destPath = new Path(definition.destination)
    Try(destFS.getFileStatus(destPath)) match {
      case Failure(_: FileNotFoundException) if options.isDryRun =>
        FileCopyResult(
          definition.source.getPath.toUri,
          definition.destination,
          definition.source.len,
          CopyActionResult.SkippedDryRun
        )
      case Failure(_: FileNotFoundException) =>
        performCopy(
          sourceFS,
          definition.source,
          destFS,
          definition.destination,
          removeExisting = false,
          ignoreErrors = options.isIgnoreErrors,
          taskAttemptID,
          options
        )
      case Failure(e) if options.isIgnoreErrors =>
        logError(
          s"Exception whilst getting destination file information [${definition.destination}]",
          e
        )
        FileCopyResult(
          definition.source.getPath.toUri,
          definition.destination,
          definition.source.len,
          CopyActionResult.Failed(e)
        )
      case Failure(e) =>
        throw e
      case Success(_) if options.isOverwrite && options.isDryRun =>
        FileCopyResult(
          definition.source.getPath.toUri,
          definition.destination,
          definition.source.len,
          CopyActionResult.SkippedDryRun
        )
      case Success(_) if options.isOverwrite =>
        performCopy(
          sourceFS,
          definition.source,
          destFS,
          definition.destination,
          removeExisting = true,
          ignoreErrors = options.isIgnoreErrors,
          taskAttemptID,
          options
        )
      case Success(d) if options.isUpdate =>
        Try {
          filesAreIdentical(
            definition.source,
            Option(sourceFS.getFileChecksum(definition.source.getPath)),
            SerializableFileStatus(d),
            Option(destFS.getFileChecksum(destPath))
          )
        } match {
          case Failure(e) if options.isIgnoreErrors =>
            logError(
              s"Exception whilst getting source and destination checksum: source [${definition.source.getPath}] destination [${definition.destination}",
              e
            )
            FileCopyResult(
              definition.source.getPath.toUri,
              definition.destination,
              definition.source.len,
              CopyActionResult.Failed(e)
            )
          case Failure(e) =>
            throw e
          case Success(true) =>
            FileCopyResult(
              definition.source.getPath.toUri,
              definition.destination,
              definition.source.len,
              CopyActionResult.SkippedIdenticalFileAlreadyExists
            )
          case Success(false) if options.isDryRun =>
            FileCopyResult(
              definition.source.getPath.toUri,
              definition.destination,
              definition.source.len,
              CopyActionResult.SkippedDryRun
            )
          case Success(false) =>
            performCopy(
              sourceFS,
              definition.source,
              destFS,
              definition.destination,
              removeExisting = true,
              ignoreErrors = options.isIgnoreErrors,
              taskAttemptID,
              options
            )
        }
      case Success(_) =>
        FileCopyResult(
          definition.source.getPath.toUri,
          definition.destination,
          definition.source.len,
          CopyActionResult.SkippedAlreadyExists
        )
    }
  }

  /** Check whether two files match, based on length and checksum. If either of the checksums are None, then checksums
    * are not used for comparison.
    */
  private[utils] def filesAreIdentical(
      f1: SerializableFileStatus,
      mc1: => Option[FileChecksum],
      f2: SerializableFileStatus,
      mc2: => Option[FileChecksum]
  ): Boolean = {
    if (f1.getLen != f2.getLen) {
      logDebug(
        s"Length [${f1.getLen}] of file [${f1.uri}] was not the same as length [${f2.getLen}] of file [${f2.uri}]. Files are not identical."
      )
      false
    } else {
      val c1 = mc1
      val c2 = mc2
      val same = mc1.flatMap(c1 => mc2.map(_ == c1)).getOrElse(true)
      if (same) {
        logDebug(
          s"CRC [$c1] of file [${f1.uri}] was the same as CRC [$c2] of file [${f2.uri}]. Files are identical."
        )
        true
      } else {
        logDebug(
          s"CRC [$c1] of file [${f1.uri}] was not the same as CRC [$c2] of file [${f2.uri}]. Files are not identical."
        )
        false
      }

    }

  }

  /** Internal copy function Only pass in true for removeExisting if the file actually exists
    */

  // Global bandwidth limiter shared across all copy operations in this JVM (executor).
  // Improved token-bucket implementation with low-latency waiting using LockSupport.parkNanos
  private object BandwidthLimiter {
    private val rate = new java.util.concurrent.atomic.AtomicLong(0L) // bytes per second, 0 = unlimited

    // token bucket state (protected by `this` monitor)
    private var tokens: Double = 0.0
    private var lastRefillNanos: Long = System.nanoTime()

    // capacity as seconds worth of bytes; use 1 second burst by default for smoothness
    private val burstSeconds: Double = 1.0

    def setRate(bytesPerSec: Long): Unit = synchronized {
      val normalized = if (bytesPerSec < 0) 0L else bytesPerSec
      rate.set(normalized)
      // ensure tokens do not exceed new capacity
      val capacity = normalized.toDouble * burstSeconds
      if (tokens > capacity) tokens = capacity
      // update last refill to avoid large elapsed interval on next refill
      lastRefillNanos = System.nanoTime()
    }

    def getRate(): Long = rate.get()

    private def refillLocked(now: Long): Unit = {
      val r = rate.get()
      if (r <= 0L) {
        tokens = 0.0
        lastRefillNanos = now
        return
      }
      val elapsed = now - lastRefillNanos
      if (elapsed <= 0) return
      val added = (elapsed.toDouble * r) / 1e9
      val capacity = r.toDouble * burstSeconds
      tokens = math.min(tokens + added, capacity)
      lastRefillNanos = now
    }

    /** Acquire permission to transfer `bytes` bytes. Blocks until tokens are available. */
    def acquire(bytes: Int): Unit = {
      val r = rate.get()
      if (r <= 0L) return // unlimited

      var remaining = bytes.toDouble
      while (remaining > 0.0) {
        checkInterrupted()
        if (rate.get() <= 0L) return
        var nanosToWait: Long = 0L
        val acquired = synchronized {
          val now = System.nanoTime()
          refillLocked(now)
          if (tokens >= remaining) {
            tokens -= remaining
            remaining = 0.0
            true
          } else {
            val need = remaining - tokens
            // consume what we have
            remaining = need
            tokens = 0.0
            // compute time to refill `need` bytes at rate r (in nanoseconds)
            val wait = math.ceil((need / r) * 1e9).toLong
            nanosToWait = if (wait < 0) 0L else wait
            false
          }
        }

        if (acquired) return

        if (nanosToWait > 0) {
          // park the thread precisely for required nanos; this yields lower-latency than Thread.sleep
          try {
            java.util.concurrent.locks.LockSupport.parkNanos(nanosToWait)
          } catch {
            case _: Throwable => // ignore, loop will re-check
          }
        } else {
          // if nanosToWait is 0 (very small), yield briefly to avoid busy-loop
          Thread.`yield`()
        }
      }
    }
  }

  /** Expose global bandwidth control for driver→executor broadcast and tests */
  def setGlobalBandwidth(bytesPerSec: Long): Unit = BandwidthLimiter.setRate(bytesPerSec)

  def getGlobalBandwidth(): Long = BandwidthLimiter.getRate()

  /** Copy bytes from input to output while using the global BandwidthLimiter. A rate <= 0 means no limit. */
  private def copyBytesThrottled(
      in: FSDataInputStream,
      out: FSDataOutputStream,
      bufferSize: Int,
      rateLimitBytesPerSec: Long
  ): Unit = {
    // rely on global limiter being set externally (driver broadcast). Do not override here.

    val buffer = new Array[Byte](bufferSize)
    var bytesRead = -1
    while ({ bytesRead = in.read(buffer); bytesRead > 0 }) {
      checkInterrupted()
      out.write(buffer, 0, bytesRead)
      // Acquire tokens for bytes just written — blocks if global usage exceeds rate
      BandwidthLimiter.acquire(bytesRead)
    }
  }

  private def checkInterrupted(): Unit = {
    if (Thread.currentThread().isInterrupted || Option(org.apache.spark.TaskContext.get()).exists(_.isInterrupted())) {
      throw new java.io.InterruptedIOException("DistCp interrupted")
    }
  }

  def performCopy(
      sourceFS: FileSystem,
      sourceFile: SerializableFileStatus,
      destFS: FileSystem,
      dest: URI,
      removeExisting: Boolean,
      ignoreErrors: Boolean,
      taskAttemptID: Long,
      options: DistCpOption
  ): FileCopyResult = {

    val destPath = new Path(dest)

    val tempPath = new Path(
      destPath.getParent,
      s".sparkdistcp.$taskAttemptID.${destPath.getName}"
    )

    Try {
      var in: Option[FSDataInputStream] = None
      var out: Option[FSDataOutputStream] = None
      try {
        in = Some(sourceFS.open(sourceFile.getPath))
        if (!destFS.exists(tempPath.getParent))
          throw new RuntimeException(
            s"Destination folder [${tempPath.getParent}] does not exist"
          )
        out = Some(destFS.create(tempPath, false))
        val bufferSize = sourceFS.getConf.getInt("io.file.buffer.size", 4096)
        val rateLimit: Long = if (options == null) 0L else options.getBandwidthLimitBytesPerSec.longValue()
        copyBytesThrottled(in.get, out.get, bufferSize, rateLimit)

      } catch {
        case e: Throwable => throw e
      } finally {
        in.foreach(_.close())
        out.foreach(_.close())
      }
    }.map { _ =>
      checkInterrupted()
      val tempFile = destFS.getFileStatus(tempPath)
      if (sourceFile.getLen != tempFile.getLen)
        throw new RuntimeException(
          s"Written file [${tempFile.getPath}] length [${tempFile.getLen}] did not match source file [${sourceFile.getPath}] length [${sourceFile.getLen}]"
        )

      if (removeExisting) {
        val res = destFS.delete(destPath, false)
        if (!res)
          throw new RuntimeException(
            s"Failed to clean up existing file [$destPath]"
          )
      }
      if (destFS.exists(destPath))
        throw new RuntimeException(
          s"Cannot create file [$destPath] as it already exists"
        )
      val res = destFS.rename(tempPath, destPath)
      if (!res)
        throw new RuntimeException(
          s"Failed to rename temporary file [$tempPath] to [$destPath]"
        )
    } match {
      case Success(_) if removeExisting =>
        FileCopyResult(
          sourceFile.getPath.toUri,
          dest,
          sourceFile.len,
          CopyActionResult.OverwrittenOrUpdated
        )
      case Success(_) =>
        FileCopyResult(
          sourceFile.getPath.toUri,
          dest,
          sourceFile.len,
          CopyActionResult.Copied
        )
      case Failure(e: java.io.InterruptedIOException) =>
        val failure = new java.io.InterruptedIOException(s"DistCp incomplete: ${sourceFile.getPath} -> $destPath")
        failure.initCause(e)
        throw failure
      case Failure(e) if ignoreErrors =>
        logError(
          s"Failed to copy file [${sourceFile.getPath}] to [$destPath]",
          e
        )
        FileCopyResult(
          sourceFile.getPath.toUri,
          dest,
          sourceFile.len,
          CopyActionResult.Failed(e)
        )
      case Failure(e) =>
        throw new java.io.IOException(s"DistCp incomplete: ${sourceFile.getPath} -> $destPath", e)
    }

  }

}
