/**
 * vivimusic Project (C) 2026
 * Licensed under GPL-3.0 | See git history for contributors
 */

package com.music.vivi.playback

import android.content.ContentProvider
import android.content.ContentValues
import android.content.Context
import android.database.Cursor
import android.net.Uri
import android.os.ParcelFileDescriptor
import java.io.File
import java.io.FileNotFoundException
import java.net.HttpURLConnection
import java.net.URL
import java.security.MessageDigest

/**
 * Android Auto only loads browse artwork from `content://` or `android.resource://` URIs, so remote
 * thumbnails are proxied through this read-only provider and cached on disk.
 */
class AutoArtworkProvider : ContentProvider() {

    override fun onCreate() = true

    override fun openFile(uri: Uri, mode: String): ParcelFileDescriptor {
        val context = context ?: throw FileNotFoundException()
        val remoteUrl = uri.lastPathSegment ?: throw FileNotFoundException()
        if (!isAllowed(remoteUrl)) throw FileNotFoundException(remoteUrl)

        val dir = File(context.cacheDir, CACHE_DIR).apply { mkdirs() }
        val file = File(dir, remoteUrl.sha1())
        if (!file.exists() || file.length() == 0L) {
            download(remoteUrl, dir, file)
            trimCache(dir)
        }
        return ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_ONLY)
    }

    private fun download(remoteUrl: String, dir: File, target: File) {
        val temp = File.createTempFile("art", ".tmp", dir)
        try {
            val connection = URL(remoteUrl).openConnection() as HttpURLConnection
            connection.connectTimeout = TIMEOUT_MS
            connection.readTimeout = TIMEOUT_MS
            try {
                if (connection.responseCode !in 200..299) throw FileNotFoundException(remoteUrl)
                connection.inputStream.use { input ->
                    temp.outputStream().use { output -> input.copyTo(output) }
                }
            } finally {
                connection.disconnect()
            }
            if (!temp.renameTo(target)) throw FileNotFoundException(remoteUrl)
        } catch (e: Exception) {
            throw FileNotFoundException(e.message)
        } finally {
            temp.delete()
        }
    }

    private fun trimCache(dir: File) {
        val files = dir.listFiles()?.takeIf { it.size > MAX_CACHED_FILES } ?: return
        files.sortedBy { it.lastModified() }
            .take(files.size - MAX_CACHED_FILES)
            .forEach { it.delete() }
    }

    override fun getType(uri: Uri): String? = null

    override fun query(
        uri: Uri,
        projection: Array<out String>?,
        selection: String?,
        selectionArgs: Array<out String>?,
        sortOrder: String?,
    ): Cursor? = null

    override fun insert(uri: Uri, values: ContentValues?): Uri? = null

    override fun delete(uri: Uri, selection: String?, selectionArgs: Array<out String>?) = 0

    override fun update(
        uri: Uri,
        values: ContentValues?,
        selection: String?,
        selectionArgs: Array<out String>?,
    ) = 0

    companion object {
        private const val CACHE_DIR = "auto_artwork"
        private const val TIMEOUT_MS = 10_000
        private const val MAX_CACHED_FILES = 400
        private val ALLOWED_HOST_SUFFIXES = listOf("googleusercontent.com", "ggpht.com", "ytimg.com", "youtube.com")

        private fun isAllowed(url: String): Boolean {
            val parsed = Uri.parse(url)
            val host = parsed.host ?: return false
            return parsed.scheme == "https" &&
                ALLOWED_HOST_SUFFIXES.any { host == it || host.endsWith(".$it") }
        }

        private fun String.sha1() = MessageDigest.getInstance("SHA-1")
            .digest(toByteArray())
            .joinToString("") { "%02x".format(it) }

        /** Returns a URI Android Auto can load, or the original one when it is already local. */
        fun artworkUri(context: Context, url: String?): Uri? {
            if (url.isNullOrBlank()) return null
            if (!isAllowed(url)) return Uri.parse(url)
            return Uri.Builder()
                .scheme("content")
                .authority("${context.packageName}.autoartwork")
                .appendPath(url)
                .build()
        }
    }
}
