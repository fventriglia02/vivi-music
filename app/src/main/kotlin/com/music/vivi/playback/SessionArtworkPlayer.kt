/**
 * vivimusic Project (C) 2026
 * Licensed under GPL-3.0 | See git history for contributors
 */

package com.music.vivi.playback

import android.graphics.Bitmap
import android.os.Handler
import androidx.media3.common.ForwardingSimpleBasePlayer
import androidx.media3.common.Player
import androidx.media3.common.util.UnstableApi
import com.google.common.util.concurrent.ListenableFuture
import com.music.vivi.utils.CoilBitmapLoader

@UnstableApi
internal class SessionArtworkPlayer(
    val delegate: Player,
    private val artworkLoader: CoilBitmapLoader,
) : ForwardingSimpleBasePlayer(delegate) {
    private val handler = Handler(delegate.applicationLooper)
    private var artworkLoad: ListenableFuture<Bitmap>? = null
    private var artworkUpdatesEnabled = true

    fun stopArtworkUpdates() {
        artworkUpdatesEnabled = false
        artworkLoad = null
    }

    override fun getState(): State {
        val state = super.getState()
        if (!artworkUpdatesEnabled) return state

        val metadata = state.currentMetadata
        val needsArtwork = !state.timeline.isEmpty && metadata.artworkData == null
        val artwork = artworkLoader.preloadPlaybackArtwork(
            metadata.artworkUri.takeIf { needsArtwork },
        )
        if (artwork !== artworkLoad) {
            artworkLoad = artwork
            artwork?.addListener(
                { if (artworkLoad === artwork) invalidateState() },
                { handler.post(it) },
            )
        }
        if (!needsArtwork || artworkLoader.hasPlaybackArtwork(artwork)) return state

        // The legacy session publishes a pending bitmap as empty, which can leave the old cover on screen.
        val placeholderMetadata = metadata.buildUpon()
            .setArtworkUri(artworkLoader.placeholderUri)
            .build()
        return state.buildUpon()
            .setPlaylist(state.timeline, state.currentTracks, placeholderMetadata)
            .build()
    }
}
