/**
 * vivimusic Project (C) 2026
 * Licensed under GPL-3.0 | See git history for contributors
 */

package com.music.vivi.playback

import android.content.ContentResolver
import android.content.Context
import android.net.Uri
import android.os.Bundle
import android.os.SystemClock
import android.util.LruCache
import androidx.annotation.DrawableRes
import androidx.annotation.StringRes
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.MediaMetadata
import androidx.media3.common.Player
import androidx.media3.common.util.UnstableApi
import androidx.media3.exoplayer.offline.Download
import androidx.media3.session.LibraryResult
import androidx.media3.session.MediaConstants
import androidx.media3.session.MediaLibraryService
import androidx.media3.session.MediaLibraryService.MediaLibrarySession
import androidx.media3.session.MediaSession
import androidx.media3.session.MediaSession.MediaItemsWithStartPosition
import androidx.media3.session.SessionCommand
import androidx.media3.session.SessionError
import androidx.media3.session.SessionResult
import com.google.common.collect.ImmutableList
import com.google.common.util.concurrent.Futures
import com.google.common.util.concurrent.ListenableFuture
import com.google.common.util.concurrent.SettableFuture
import com.music.innertube.YouTube
import com.music.innertube.YouTubeConstants
import com.music.innertube.models.AlbumItem
import com.music.innertube.models.ArtistItem
import com.music.innertube.models.PlaylistItem
import com.music.innertube.models.SongItem
import com.music.innertube.models.WatchEndpoint
import com.music.innertube.models.YTItem
import com.music.innertube.models.filterExplicit
import com.music.innertube.models.filterVideoSongs
import com.music.innertube.models.filterYoutubeShorts
import com.music.innertube.pages.AlbumPage
import com.music.innertube.pages.ArtistPage
import com.music.innertube.pages.BrowseResult
import com.music.innertube.pages.ChartsPage
import com.music.innertube.pages.ExplorePage
import com.music.innertube.pages.HomePage
import com.music.innertube.pages.PlaylistPage
import com.music.innertube.pages.SearchSummaryPage
import com.music.innertube.utils.completed
import com.music.vivi.R
import com.music.vivi.constants.HideExplicitKey
import com.music.vivi.constants.HideVideoSongsKey
import com.music.vivi.constants.HideYoutubeShortsKey
import com.music.vivi.constants.MediaSessionConstants
import com.music.vivi.constants.PauseSearchHistoryKey
import com.music.vivi.constants.QuickPicks
import com.music.vivi.constants.QuickPicksKey
import com.music.vivi.constants.SongSortType
import com.music.vivi.db.MusicDatabase
import com.music.vivi.db.entities.Album
import com.music.vivi.db.entities.Artist
import com.music.vivi.db.entities.Playlist
import com.music.vivi.db.entities.PlaylistEntity
import com.music.vivi.db.entities.SearchHistory
import com.music.vivi.db.entities.Song
import com.music.vivi.extensions.filterExplicit
import com.music.vivi.extensions.filterVideoSongs
import com.music.vivi.extensions.toEnum
import com.music.vivi.extensions.toMediaItem
import com.music.vivi.extensions.toggleRepeatMode
import com.music.vivi.models.toMediaMetadata
import com.music.vivi.playback.queues.ListQueue
import com.music.vivi.playback.queues.Queue
import com.music.vivi.playback.queues.YouTubePlaylistQueue
import com.music.vivi.playback.queues.YouTubeQueue
import com.music.vivi.ui.utils.resize
import com.music.vivi.utils.dataStore
import com.music.vivi.utils.getAsync
import com.music.vivi.utils.reportException
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.guava.await
import kotlinx.coroutines.guava.future
import kotlinx.coroutines.launch
import kotlinx.coroutines.plus
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.ConcurrentHashMap
import javax.inject.Inject

/**
 * Android Auto / external browser tree, modelled on the YouTube Music car UI:
 * four tabs (Home, Recent, Library, Explore), grouped grids, YouTube album/artist/playlist pages
 * and grouped online search.
 */
@androidx.annotation.OptIn(UnstableApi::class)
class MediaLibrarySessionCallback
@Inject
constructor(
    @ApplicationContext val context: Context,
    val database: MusicDatabase,
    val downloadUtil: DownloadUtil,
) : MediaLibrarySession.Callback {
    private val scope = CoroutineScope(Dispatchers.Main) + Job()
    lateinit var service: MusicService
    var toggleLike: () -> Unit = {}
    var toggleStartRadio: () -> Unit = {}
    var toggleLibrary: () -> Unit = {}

    private class CachedValue(val value: Any, val loadedAt: Long)

    // Keeps browsed lists stable so that what the user sees is what gets queued on tap.
    private val cache = LruCache<String, CachedValue>(CACHE_SIZE)
    private val cacheLocks = ConcurrentHashMap<String, Mutex>()

    // Online songs shown while browsing, so a tap can show the song right away while its radio loads.
    private val knownSongs = LruCache<String, SongItem>(KNOWN_SONGS_SIZE)
    private var recentObserverJob: Job? = null

    private data class BrowseSnapshot(val count: Int, val trackIds: Set<String>)
    private data class SearchSnapshot(val query: String, val items: BrowseSnapshot)

    private val browsedLists = LruCache<String, BrowseSnapshot>(CACHE_SIZE)
    private val browsedSearches = LruCache<MediaSession.ControllerInfo, SearchSnapshot>(CACHE_SIZE)
    private var playingTrackId: String? = null

    // Search state is only touched on the main thread (session callbacks and [scope]).
    private var pendingSearch: String? = null
    private var searchSaveJob: Job? = null
    private var lastSavedSearch: Pair<String, Long>? = null

    override fun onConnect(
        session: MediaSession,
        controller: MediaSession.ControllerInfo,
    ): MediaSession.ConnectionResult {
        val connectionResult = super.onConnect(session, controller)
        return MediaSession.ConnectionResult.accept(
            connectionResult.availableSessionCommands
                .buildUpon()
                .add(MediaSessionConstants.CommandToggleLike)
                .add(MediaSessionConstants.CommandToggleStartRadio)
                .add(MediaSessionConstants.CommandToggleLibrary)
                .add(MediaSessionConstants.CommandToggleShuffle)
                .add(MediaSessionConstants.CommandToggleRepeatMode)
                .build(),
            connectionResult.availablePlayerCommands,
        )
    }

    override fun onCustomCommand(
        session: MediaSession,
        controller: MediaSession.ControllerInfo,
        customCommand: SessionCommand,
        args: Bundle,
    ): ListenableFuture<SessionResult> {
        when (customCommand.customAction) {
            MediaSessionConstants.ACTION_TOGGLE_LIKE -> toggleLike()
            MediaSessionConstants.ACTION_TOGGLE_START_RADIO -> toggleStartRadio()
            MediaSessionConstants.ACTION_TOGGLE_LIBRARY -> toggleLibrary()
            MediaSessionConstants.ACTION_TOGGLE_SHUFFLE -> session.player.shuffleModeEnabled =
                !session.player.shuffleModeEnabled

            MediaSessionConstants.ACTION_TOGGLE_REPEAT_MODE -> session.player.toggleRepeatMode()
        }
        return Futures.immediateFuture(SessionResult(SessionResult.RESULT_SUCCESS))
    }

    /**
     * Intercepts skip commands coming from *external* controllers — the media
     * notification, Bluetooth/headset buttons, Android Auto, wearables, etc.
     * (In-app UI calls the service's player directly and is handled instead
     * by [PlayerConnection.seekToNext]/[PlayerConnection.seekToPrevious].)
     *
     * Note: this callback is marked deprecated upstream in favor of
     * [MediaSession.setAvailableCommands] + [MediaSession.getControllerForCurrentRequest],
     * but it's still the simplest way to intercept-and-replace a specific
     * player command's handling and remains functional as of media3 1.7.1.
     *
     * When crossfade-on-manual-skip is enabled we perform the crossfaded
     * transition ourselves and return [SessionResult.RESULT_INFO_SKIPPED] so
     * the session reports the command as handled without *also* running its
     * normal instant seek. Otherwise we defer to the default behavior.
     */
    override fun onPlayerCommandRequest(
        session: MediaSession,
        controller: MediaSession.ControllerInfo,
        playerCommand: Int,
    ): Int {
        if (!::service.isInitialized) {
            return super.onPlayerCommandRequest(session, controller, playerCommand)
        }

        val handledWithCrossfade = when (playerCommand) {
            Player.COMMAND_SEEK_TO_NEXT, Player.COMMAND_SEEK_TO_NEXT_MEDIA_ITEM ->
                service.manualSkipToNextWithCrossfade()
            Player.COMMAND_SEEK_TO_PREVIOUS, Player.COMMAND_SEEK_TO_PREVIOUS_MEDIA_ITEM ->
                service.manualSkipToPreviousWithCrossfade()
            else -> false
        }

        return if (handledWithCrossfade) {
            SessionResult.RESULT_INFO_SKIPPED
        } else {
            if (playerCommand == Player.COMMAND_SEEK_TO_NEXT ||
                playerCommand == Player.COMMAND_SEEK_TO_NEXT_MEDIA_ITEM ||
                playerCommand == Player.COMMAND_SEEK_TO_PREVIOUS ||
                playerCommand == Player.COMMAND_SEEK_TO_PREVIOUS_MEDIA_ITEM
            ) {
                service.cancelCrossfadeIfActive()
            }
            super.onPlayerCommandRequest(session, controller, playerCommand)
        }
    }

    @Deprecated("Deprecated in MediaLibrarySession.Callback")
    override fun onPlaybackResumption(
        mediaSession: MediaSession,
        controller: MediaSession.ControllerInfo
    ): ListenableFuture<MediaItemsWithStartPosition> {
        return SettableFuture.create<MediaItemsWithStartPosition>()
    }

    override fun onGetLibraryRoot(
        session: MediaLibrarySession,
        browser: MediaSession.ControllerInfo,
        params: MediaLibraryService.LibraryParams?,
    ): ListenableFuture<LibraryResult<MediaItem>> =
        Futures.immediateFuture(
            LibraryResult.ofItem(
                rootMediaItem(),
                params.withContentStyleHints(),
            ),
        )

    override fun onGetChildren(
        session: MediaLibrarySession,
        browser: MediaSession.ControllerInfo,
        parentId: String,
        page: Int,
        pageSize: Int,
        params: MediaLibraryService.LibraryParams?,
    ): ListenableFuture<LibraryResult<ImmutableList<MediaItem>>> {
        if (parentId == MusicService.RECENT || parentId == MusicService.RECENT_SEARCH) observeRecent(session)
        // Opening a detail page (album, artist, playlist...) also confirms a pending search.
        if ('/' in parentId) commitPendingSearch()
        return scope.future {
            val (children, snapshot) = withContext(Dispatchers.IO) {
                val items = try {
                    childrenOf(parentId)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    reportException(e)
                    emptyList()
                }
                items.paginate(page, pageSize) to items.browseSnapshot()
            }
            browsedLists.put(parentId, snapshot)
            val activeId = session.activeTrackId()
            LibraryResult.ofItemList(children.map { it.withPlayingIndicator(activeId) }, params)
        }
    }

    private fun MediaLibrarySession.activeTrackId() =
        player.currentMediaItem?.mediaId?.takeIf { player.isPlaying }

    private fun MediaItem.browseTrackId(): String? = mediaId.substringAfterLast('/')
        .takeIf {
            mediaMetadata.isPlayable == true &&
                it != MusicService.SHUFFLE_ACTION && it != MusicService.RADIO_ACTION &&
                !mediaId.startsWith("${MusicService.HOME}/")
        }

    private fun List<MediaItem>.browseSnapshot() =
        BrowseSnapshot(size, mapNotNullTo(mutableSetOf()) { it.browseTrackId() })

    private fun MediaItem.withPlayingIndicator(activeId: String?): MediaItem {
        if (activeId == null || browseTrackId() != activeId) return this
        val extras = Bundle(mediaMetadata.extras ?: Bundle()).apply {
            putParcelableArrayList(PLAYING_INDICATOR_KEY, arrayListOf(drawableUri(R.drawable.equalizer)))
        }
        return buildUpon().setMediaMetadata(mediaMetadata.buildUpon().setExtras(extras).build()).build()
    }

    fun refreshPlayingIndicator(session: MediaLibrarySession) {
        val activeId = session.activeTrackId()
        val previousId = playingTrackId
        if (activeId == previousId) return
        playingTrackId = activeId

        fun BrowseSnapshot.isAffected() =
            (activeId != null && activeId in trackIds) || (previousId != null && previousId in trackIds)

        browsedLists.snapshot().forEach { (parentId, snapshot) ->
            if (snapshot.isAffected()) session.notifyChildrenChanged(parentId, snapshot.count, null)
        }
        browsedSearches.snapshot().forEach { (browser, search) ->
            if (browser in session.connectedControllers && search.items.isAffected()) {
                session.notifySearchResultChanged(browser, search.query, search.items.count, null)
            }
        }
    }

    override fun onDisconnected(session: MediaSession, controller: MediaSession.ControllerInfo) {
        browsedSearches.remove(controller)
        super.onDisconnected(session, controller)
    }

    /** Android Auto caches browsed lists, so Recent must be refreshed when history changes. */
    private fun observeRecent(session: MediaLibrarySession) {
        if (recentObserverJob?.isActive == true) return
        recentObserverJob = scope.launch {
            combine(
                database.searchHistory()
                    .distinctUntilChanged()
                    .onEach { session.notifyChildrenChanged(MusicService.RECENT_SEARCH, it.size, null) }
                    .map { it.isNotEmpty() }
                    .distinctUntilChanged(),
                recentSongs(),
            ) { hasSearches, songs -> Triple(hasSearches, songs.map { it.id }, recentAlbums(songs)) }
                .distinctUntilChanged()
                .drop(1)
                .catch { reportException(it) }
                .collect { (hasSearches, songs, albums) ->
                    val count = songs.size + albums.size + if (hasSearches) 1 else 0
                    session.notifyChildrenChanged(MusicService.RECENT, count, null)
                }
        }
    }

    override fun onGetItem(
        session: MediaLibrarySession,
        browser: MediaSession.ControllerInfo,
        mediaId: String,
    ): ListenableFuture<LibraryResult<MediaItem>> =
        scope.future {
            withContext(Dispatchers.IO) { getMediaItem(mediaId) }?.let {
                LibraryResult.ofItem(it.withPlayingIndicator(session.activeTrackId()), null)
            } ?: LibraryResult.ofError(SessionError.ERROR_UNKNOWN)
        }

    override fun onSearch(
        session: MediaLibrarySession,
        browser: MediaSession.ControllerInfo,
        query: String,
        params: MediaLibraryService.LibraryParams?
    ): ListenableFuture<LibraryResult<Void>> {
        browsedSearches.remove(browser)
        val trimmedQuery = query.trim()
        if (trimmedQuery.isNotEmpty()) {
            pendingSearch = trimmedQuery
            searchSaveJob?.cancel()
            searchSaveJob = scope.launch {
                delay(SEARCH_SAVE_DELAY_MS)
                commitPendingSearch()
            }
        }
        session.notifySearchResultChanged(browser, query, 1, params)
        return Futures.immediateFuture(LibraryResult.ofVoid())
    }

    /**
     * Android Auto runs a search for every typed character, so only the final query is stored:
     * the one the user picks a result from, or the one left unchanged for [SEARCH_SAVE_DELAY_MS].
     * A partial query saved moments earlier while typing slowly is replaced by the longer one.
     */
    private fun commitPendingSearch() {
        val query = pendingSearch ?: return
        pendingSearch = null
        searchSaveJob?.cancel()
        val now = SystemClock.elapsedRealtime()
        val superseded = lastSavedSearch
            ?.takeIf { (saved, savedAt) ->
                now - savedAt < SEARCH_SESSION_MS &&
                    saved != query &&
                    (query.startsWith(saved, ignoreCase = true) || saved.startsWith(query, ignoreCase = true))
            }?.first
        lastSavedSearch = query to now
        scope.launch(Dispatchers.IO) {
            try {
                if (context.dataStore.getAsync(PauseSearchHistoryKey, false)) return@launch
                val stale = superseded?.let { saved ->
                    database.searchHistory(saved).first().firstOrNull { it.query == saved }
                }
                database.query {
                    stale?.let { delete(it) }
                    insert(SearchHistory(query = query))
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                reportException(e)
            }
        }
    }

    override fun onGetSearchResult(
        session: MediaLibrarySession,
        browser: MediaSession.ControllerInfo,
        query: String,
        page: Int,
        pageSize: Int,
        params: MediaLibraryService.LibraryParams?
    ): ListenableFuture<LibraryResult<ImmutableList<MediaItem>>> =
        scope.future {
            val trimmedQuery = query.trim()
            val results = if (trimmedQuery.isEmpty()) {
                emptyList()
            } else {
                try {
                    withContext(Dispatchers.IO) { searchChildren(trimmedQuery) }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    reportException(e)
                    emptyList()
                }
            }
            browsedSearches.put(browser, SearchSnapshot(query, results.browseSnapshot()))
            val activeId = session.activeTrackId()
            LibraryResult.ofItemList(results.paginate(page, pageSize).map { it.withPlayingIndicator(activeId) }, params)
        }

    override fun onSetMediaItems(
        mediaSession: MediaSession,
        controller: MediaSession.ControllerInfo,
        mediaItems: MutableList<MediaItem>,
        startIndex: Int,
        startPositionMs: Long,
    ): ListenableFuture<MediaItemsWithStartPosition> {
        commitPendingSearch()
        return scope.future {
            val defaultResult = MediaItemsWithStartPosition(emptyList(), startIndex, startPositionMs)
            val item = mediaItems.firstOrNull() ?: return@future defaultResult
            val result = try {
                if (item.mediaId.isEmpty()) {
                    // Voice requests ("play X") arrive as an item with only a search query.
                    playFromSearch(item.requestMetadata.searchQuery)
                } else {
                    playMediaId(item.mediaId)
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                reportException(e)
                null
            }
            result?.let { prefetchArtwork(mediaSession, it) }
            result ?: defaultResult
        }
    }

    /**
     * Media3 publishes the new title right away but loads the artwork bitmap afterwards, so Android Auto
     * keeps showing the previous cover meanwhile. Warming the image cache makes that load near-instant.
     */
    private suspend fun prefetchArtwork(session: MediaSession, result: MediaItemsWithStartPosition) {
        val item = result.mediaItems.getOrNull(result.startIndex) ?: return
        val future = session.bitmapLoader.loadBitmapFromMetadata(item.mediaMetadata) ?: return
        withTimeoutOrNull(ARTWORK_PREFETCH_TIMEOUT_MS) {
            try {
                future.await()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                null
            }
        }
    }

    // region Browse tree

    private suspend fun childrenOf(parentId: String): List<MediaItem> =
        when (parentId) {
            MusicService.ROOT -> rootChildren()
            MusicService.HOME -> homeChildren()
            MusicService.RECENT -> recentChildren()
            MusicService.LIBRARY -> libraryChildren()
            MusicService.EXPLORE -> exploreChildren()
            MusicService.YOUTUBE_CHARTS -> chartsChildren()
            MusicService.RECENT_SEARCH -> database.searchHistory().first().map { recentSearchMediaItem(it.query) }
            MusicService.SONG -> database.songsByCreateDateAsc().first().map { it.toPlayableItem(MusicService.SONG) }
            MusicService.ARTIST -> database.artistsByCreateDateAsc().first().map { it.toBrowsableItem() }
            MusicService.ALBUM -> database.albumsByCreateDateAsc().first().map { it.toBrowsableItem() }
            MusicService.PLAYLIST -> playlistsChildren()
            else -> {
                val id = parentId.substringAfter("/")
                when (parentId.substringBefore("/")) {
                    MusicService.RECENT_SEARCH -> searchChildren(Uri.decode(id))
                    MusicService.ARTIST -> withShuffle(
                        parentId,
                        database.artistSongsByCreateDateAsc(id).first().map { it.toPlayableItem(parentId) },
                    )
                    MusicService.ALBUM -> withShuffle(
                        parentId,
                        database.albumSongs(id).first().map { it.toPlayableItem(parentId) },
                    )
                    MusicService.PLAYLIST -> withShuffle(
                        parentId,
                        localPlaylistSongs(id).map { it.toPlayableItem(parentId) },
                    )
                    MusicService.YOUTUBE_PLAYLIST -> youtubePlaylistChildren(id)
                    MusicService.YOUTUBE_ALBUM -> youtubeAlbumChildren(id)
                    MusicService.YOUTUBE_ARTIST -> youtubeArtistChildren(id)
                    MusicService.YOUTUBE_BROWSE -> browseChildren(id)
                    else -> emptyList()
                }
            }
        }

    private fun rootMediaItem() = MediaItem
        .Builder()
        .setMediaId(MusicService.ROOT)
        .setMediaMetadata(
            MediaMetadata
                .Builder()
                .setTitle(str(R.string.app_name))
                .setIsPlayable(false)
                .setIsBrowsable(true)
                .setMediaType(MediaMetadata.MEDIA_TYPE_FOLDER_MIXED)
                .build(),
        ).build()

    // Android Auto renders up to four browsable root children as tabs.
    private fun rootChildren() = listOf(
        browsableMediaItem(
            MusicService.HOME,
            str(R.string.home),
            iconUri = drawableUri(R.drawable.home_filled),
            browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
            playableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
        ),
        browsableMediaItem(
            MusicService.RECENT,
            str(R.string.recent),
            iconUri = drawableUri(R.drawable.history),
            browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
            playableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
        ),
        browsableMediaItem(
            MusicService.LIBRARY,
            str(R.string.filter_library),
            iconUri = drawableUri(R.drawable.library_music),
            browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_CATEGORY_LIST_ITEM,
        ),
        browsableMediaItem(
            MusicService.EXPLORE,
            str(R.string.explore),
            iconUri = drawableUri(R.drawable.explore_outlined),
            browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
        ),
    )

    private suspend fun localHomeSongs(seen: MutableSet<String>): Pair<List<Song>, List<Song>> {
        val favorites = cached("home:forgotten_favorites") {
            database.forgottenFavorites().first().shuffled().takeIf { it.isNotEmpty() }
        }.orEmpty().filterExplicit(hideExplicit()).filterVideoSongs(hideVideoSongs())
            .homeSelection(seen) { it.id }
        val picks = quickPicks().homeSelection(seen) { it.id }
        return picks to favorites
    }

    private suspend fun homeChildren(): List<MediaItem> = buildList {
        val seen = recentSongs().first().mapTo(mutableSetOf()) { it.id }
        val (picks, favorites) = localHomeSongs(seen)
        val feed = youtubeHomeSections().flatMap { it.items }
            .filterExplicit(hideExplicit()).filterVideoSongs(hideVideoSongs()).filterYoutubeShorts(hideYoutubeShorts())

        val mixes = feed.filterIsInstance<PlaylistItem>().filter { it.mixId.startsWith("RD") && !it.isEditable }
        if (mixes.isNotEmpty()) {
            val saved = database.playlistsByCreateDateAsc().first()
                .mapNotNullTo(mutableSetOf()) { it.playlist.browseId?.removePrefix("VL") }
            withTimeoutOrNull(1_500L) { accountPlaylists() }?.let { playlists ->
                playlists.mapTo(saved) { it.mixId }
                mixes.homeSelection(saved) { it.mixId }.mapTo(this) { it.mixMediaItem() }
            }
        }

        val group = str(R.string.auto_discovery_radio)
        if (picks.size == HOME_GROUP_SIZE) add(playAllQuickPicksItem())
        picks.mapTo(this) { it.toPlayableItem(MusicService.RADIO, group) }
        feed.filterIsInstance<SongItem>().homeSelection(seen, HOME_GROUP_SIZE - picks.size) { it.id }
            .mapTo(this) { it.toPlayableItem(MusicService.RADIO, group) }

        favorites.mapTo(this) { it.toPlayableItem(MusicService.RADIO, str(R.string.forgotten_favorites)) }
    }

    private val PlaylistItem.mixId get() = id.removePrefix("VL")

    private fun PlaylistItem.mixMediaItem() = playableMediaItem(
        "${MusicService.HOME}/$mixId",
        title,
        author?.name,
        artwork(thumbnail),
        str(R.string.auto_mixes),
    )

    private fun cachedMix(id: String) = peek<List<HomePage.Section>>("home:youtube")
        ?.asSequence()?.flatMap { it.items }?.filterIsInstance<PlaylistItem>()?.firstOrNull { it.mixId == id }

    private suspend fun youtubeHomeSections(): List<HomePage.Section> =
        cached("home:youtube") {
            val firstPage = withTimeoutOrNull(HOME_TIMEOUT_MS) { YouTube.home().getOrThrow() }
                ?: return@cached null
            val sections = firstPage.sections.toMutableList()
            var continuation = firstPage.continuation
            var fetched = 0
            withTimeoutOrNull(1_000L) {
                while (continuation != null && fetched < HOME_CONTINUATIONS) {
                    val token = continuation ?: break
                    val page = YouTube.home(token).getOrNull() ?: break
                    sections += page.sections
                    continuation = page.continuation
                    fetched++
                }
            }
            sections.takeIf { it.isNotEmpty() }
        }.orEmpty()

    private suspend fun accountPlaylists(): List<PlaylistItem> {
        if (YouTube.cookie == null) return emptyList()
        return cached("account_playlists") {
            YouTube.library("FEmusic_liked_playlists").completed().getOrThrow()
                .items
                .filterIsInstance<PlaylistItem>()
                .filterNot { it.id == "SE" }
                .takeIf { it.isNotEmpty() }
        }.orEmpty()
    }

    private suspend fun quickPicks(): List<Song> =
        cached("home:quick_picks") {
            localQuickPicks(hideVideoSongs()).takeIf { it.isNotEmpty() }
        }.orEmpty().filterExplicit(hideExplicit()).filterVideoSongs(hideVideoSongs())

    private suspend fun localQuickPicks(hideVideoSongs: Boolean): List<Song> =
        when (context.dataStore.data.first()[QuickPicksKey].toEnum(QuickPicks.QUICK_PICKS)) {
            QuickPicks.QUICK_PICKS ->
                (
                    database.quickPicks().first().filterVideoSongs(hideVideoSongs) +
                        database.forgottenFavorites().first().filterVideoSongs(hideVideoSongs).take(8)
                    )
                    .distinctBy { it.id }
                    .shuffled()
                    .take(QUICK_PICKS_SIZE)
                    .ifEmpty {
                        database.likedSongsByCreateDateAsc().first()
                            .filterVideoSongs(hideVideoSongs).shuffled().take(QUICK_PICKS_SIZE)
                    }
                    .ifEmpty {
                        val fromTimeStamp = System.currentTimeMillis() - 365L * 24 * 60 * 60 * 1000
                        database.mostPlayedSongs(fromTimeStamp, limit = QUICK_PICKS_SIZE).first()
                            .filterVideoSongs(hideVideoSongs).shuffled().take(QUICK_PICKS_SIZE)
                    }
                    .ifEmpty {
                        database.songsByCreateDateAsc().first()
                            .filterVideoSongs(hideVideoSongs).shuffled().take(QUICK_PICKS_SIZE)
                    }

            QuickPicks.LAST_LISTEN -> {
                val lastSong = database.events().first().firstOrNull()?.song
                if (lastSong != null && database.hasRelatedSongs(lastSong.id)) {
                    database.getRelatedSongs(lastSong.id).first()
                        .filterVideoSongs(hideVideoSongs).shuffled().take(QUICK_PICKS_SIZE)
                } else {
                    emptyList()
                }
            }
        }

    private fun recentSongs() = database.recentlyPlayedSongs(RECENT_SONGS_SIZE)
        .map { it.filterVideoSongs(hideVideoSongs()) }

    private data class RecentAlbum(val id: String, val title: String, val thumbnailUrl: String?)

    private fun recentAlbums(songs: List<Song>) = songs.asSequence()
        .mapNotNull { track ->
            // Local album navigation requires a song_album_map relation. YouTube can open by ID alone.
            val id = track.album?.id
                ?: track.song.albumId?.takeIf { it.startsWith(YOUTUBE_ALBUM_PREFIX) }
                ?: return@mapNotNull null
            val title = track.album?.title ?: track.song.albumName ?: return@mapNotNull null
            if (id.isBlank() || title.isBlank()) return@mapNotNull null
            RecentAlbum(id, title, track.album?.thumbnailUrl ?: track.thumbnailUrl)
        }
        .distinctBy { it.id }
        .take(RECENT_ALBUMS_SIZE)
        .toList()

    private suspend fun recentChildren(): List<MediaItem> = buildList {
        if (database.searchHistory().first().isNotEmpty()) add(recentSearchFolder())
        val songs = recentSongs().first()
        val albumGroup = str(R.string.albums)
        recentAlbums(songs).forEach { album ->
            add(
                browsableMediaItem(
                    albumMediaId(album.id),
                    album.title,
                    iconUri = artwork(album.thumbnailUrl) ?: drawableUri(R.drawable.album),
                    mediaType = MediaMetadata.MEDIA_TYPE_ALBUM,
                    groupTitle = albumGroup,
                ),
            )
        }
        val songGroup = str(R.string.songs)
        songs.mapTo(this) { it.toPlayableItem(MusicService.RADIO, songGroup) }
    }

    private suspend fun libraryChildren(): List<MediaItem> = listOf(
        likedSongsMediaItem(database.likedSongsCount().first()),
        downloadedSongsMediaItem(downloadedCount()),
        browsableMediaItem(
            MusicService.PLAYLIST,
            str(R.string.playlists),
            iconUri = drawableUri(R.drawable.queue_music),
            mediaType = MediaMetadata.MEDIA_TYPE_FOLDER_PLAYLISTS,
            browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
        ),
        browsableMediaItem(
            MusicService.ALBUM,
            str(R.string.albums),
            iconUri = drawableUri(R.drawable.album),
            mediaType = MediaMetadata.MEDIA_TYPE_FOLDER_ALBUMS,
            browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
        ),
        browsableMediaItem(
            MusicService.ARTIST,
            str(R.string.artists),
            iconUri = drawableUri(R.drawable.artist),
            mediaType = MediaMetadata.MEDIA_TYPE_FOLDER_ARTISTS,
            browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
        ),
        browsableMediaItem(
            MusicService.SONG,
            str(R.string.songs),
            iconUri = drawableUri(R.drawable.music_note),
        ),
    )

    private suspend fun playlistsChildren(): List<MediaItem> {
        val playlists = database.playlistsByCreateDateAsc().first()
        val local = playlists.map { it.toBrowsableItem() }
        val group = str(R.string.your_youtube_playlists)
        val localBrowseIds = playlists.mapNotNull { it.playlist.browseId }.toSet()
        val online = accountPlaylists()
            .filterYoutubeShorts(hideYoutubeShorts())
            .filterNot { it.id in localBrowseIds }
            .map { it.toAutoMediaItem(group) }
        return local + online
    }

    private suspend fun exploreChildren(): List<MediaItem> {
        val items = mutableListOf(
            browsableMediaItem(
                MusicService.YOUTUBE_CHARTS,
                str(R.string.charts),
                iconUri = drawableUri(R.drawable.trending_up),
                browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
            ),
        )
        val explore = cached<ExplorePage>("explore") { YouTube.explore().getOrThrow() } ?: return items

        val newReleasesGroup = str(R.string.new_release_albums)
        items += explore.newReleaseAlbums
            .filterExplicit(hideExplicit())
            .take(EXPLORE_GROUP_SIZE)
            .map { it.toAutoMediaItem(newReleasesGroup) }

        val moodGroup = str(R.string.mood_and_genres)
        items += explore.moodAndGenres.take(MOODS_SIZE).map { mood ->
            browsableMediaItem(
                browseMediaId(mood.endpoint.browseId, mood.endpoint.params),
                mood.title,
                iconUri = drawableUri(R.drawable.discover_tune),
                browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
                groupTitle = moodGroup,
            )
        }
        return items
    }

    private suspend fun chartsChildren(): List<MediaItem> {
        val charts = cached<ChartsPage>("charts") {
            YouTube.getChartsPage(resolveAudioArt = false).getOrThrow()
        } ?: return emptyList()
        val hideExplicit = hideExplicit()
        val hideVideoSongs = hideVideoSongs()
        val hideYoutubeShorts = hideYoutubeShorts()
        return charts.sections.flatMap { section ->
            section.items
                .filterExplicit(hideExplicit)
                .filterVideoSongs(hideVideoSongs)
                .filterYoutubeShorts(hideYoutubeShorts)
                .take(CHARTS_GROUP_SIZE)
                .map { it.toAutoMediaItem(section.title) }
        }
    }

    private suspend fun browseChildren(encodedArgs: String): List<MediaItem> {
        val browseId = Uri.decode(encodedArgs.substringBefore("/"))
        val params = Uri.decode(encodedArgs.substringAfter("/", "")).ifEmpty { null }
        val result = browseResult(browseId, params)
            ?.filterExplicit(hideExplicit())
            ?.filterVideoSongs(hideVideoSongs())
            ?.filterYoutubeShorts(hideYoutubeShorts())
            ?: return emptyList()
        return result.items.flatMap { section ->
            section.items.take(BROWSE_GROUP_SIZE).map { it.toAutoMediaItem(section.title) }
        }
    }

    private suspend fun youtubeAlbumChildren(albumId: String): List<MediaItem> {
        val parentId = "${MusicService.YOUTUBE_ALBUM}/$albumId"
        val page = albumPage(albumId)
        val songs = if (page != null) {
            page.songs
                .filterExplicit(hideExplicit())
                .filterVideoSongs(hideVideoSongs())
                .map { it.toPlayableItem(parentId) }
        } else {
            database.albumSongs(albumId).first().map { it.toPlayableItem(parentId) }
        }
        return withShuffle(parentId, songs)
    }

    private suspend fun youtubeArtistChildren(artistId: String): List<MediaItem> {
        val parentId = "${MusicService.YOUTUBE_ARTIST}/$artistId"
        val page = artistPage(artistId)
        if (page == null) {
            val localParentId = "${MusicService.ARTIST}/$artistId"
            return withShuffle(
                localParentId,
                database.artistSongsByCreateDateAsc(artistId).first().map { it.toPlayableItem(localParentId) },
            )
        }

        val actions = listOfNotNull(
            page.artist.shuffleEndpoint?.let { shuffleMediaItem(parentId) },
            page.artist.radioEndpoint?.let { radioActionMediaItem(parentId) },
        )
        val hideExplicit = hideExplicit()
        val hideVideoSongs = hideVideoSongs()
        val hideYoutubeShorts = hideYoutubeShorts()
        val sections = page.sections.flatMap { section ->
            section.items
                .filterExplicit(hideExplicit)
                .filterVideoSongs(hideVideoSongs)
                .filterYoutubeShorts(hideYoutubeShorts)
                .take(ARTIST_GROUP_SIZE)
                .map { it.toAutoMediaItem(section.title) }
        }
        return actions + sections
    }

    private suspend fun youtubePlaylistChildren(playlistId: String): List<MediaItem> {
        val parentId = "${MusicService.YOUTUBE_PLAYLIST}/$playlistId"
        val page = playlistPage(playlistId) ?: return emptyList()
        val songs = page.songs
            .filterExplicit(hideExplicit())
            .filterVideoSongs(hideVideoSongs())
            .take(MAX_PLAYLIST_SONGS)
            .map { it.toPlayableItem(parentId) }
        return withShuffle(parentId, songs)
    }

    private suspend fun searchChildren(query: String): List<MediaItem> {
        val online = searchSummary(query)?.summaries.orEmpty().flatMap { summary ->
            val group = searchGroupTitle(summary.title)
            summary.items.take(SEARCH_GROUP_SIZE).map { it.toAutoMediaItem(group) }
        }
        if (online.isNotEmpty()) return online

        val parentId = "${MusicService.SEARCH}/${Uri.encode(query)}"
        val group = str(R.string.songs)
        return searchLocalSongs(query).map { it.toPlayableItem(parentId, group) }
    }

    private fun searchGroupTitle(title: String) = when (title) {
        YouTubeConstants.DEFAULT_TOP_RESULT -> str(R.string.top_result)
        "Songs" -> str(R.string.songs)
        "Albums" -> str(R.string.albums)
        "Artists" -> str(R.string.artists)
        "Playlists", "Community playlists", "Featured playlists" -> str(R.string.playlists)
        "Videos" -> str(R.string.videos)
        else -> title
    }

    private suspend fun searchLocalSongs(query: String): List<Song> {
        val localSongs = database.allSongs().first().filter { song ->
            song.song.title.contains(query, ignoreCase = true) ||
                song.artists.any { it.name.contains(query, ignoreCase = true) } ||
                song.album?.title?.contains(query, ignoreCase = true) == true
        }
        val artistSongs = database.searchArtists(query).first().flatMap { artist ->
            database.artistSongsByCreateDateAsc(artist.id).first()
        }
        val albumSongs = database.searchAlbums(query).first().flatMap { album ->
            database.albumSongs(album.id).first()
        }
        val playlistSongs = database.searchPlaylists(query).first().flatMap { playlist ->
            database.playlistSongs(playlist.id).first().map { it.song }
        }
        return (localSongs + artistSongs + albumSongs + playlistSongs)
            .distinctBy { it.id }
            .filterVideoSongs(hideVideoSongs())
    }

    private suspend fun localPlaylistSongs(playlistId: String): List<Song> =
        when (playlistId) {
            PlaylistEntity.LIKED_PLAYLIST_ID -> database.likedSongs(SongSortType.CREATE_DATE, true)

            PlaylistEntity.DOWNLOADED_PLAYLIST_ID -> {
                val downloads = downloadUtil.downloads.value
                database
                    .allSongs()
                    .flowOn(Dispatchers.IO)
                    .map { songs ->
                        songs
                            .filter { downloads[it.id]?.state == Download.STATE_COMPLETED }
                            .sortedBy { downloads[it.id]?.updateTimeMs ?: 0L }
                    }
            }

            else -> database.playlistSongs(playlistId).map { list -> list.map { it.song } }
        }.first()

    private suspend fun localPlaylistTitle(playlistId: String): String? =
        when (playlistId) {
            PlaylistEntity.LIKED_PLAYLIST_ID -> str(R.string.liked_songs)
            PlaylistEntity.DOWNLOADED_PLAYLIST_ID -> str(R.string.downloaded_songs)
            else -> database.playlist(playlistId).first()?.playlist?.name
        }

    private fun downloadedCount() =
        downloadUtil.downloads.value.count { it.value.state == Download.STATE_COMPLETED }

    // endregion

    // region Remote pages

    private suspend fun albumPage(albumId: String) =
        cached<AlbumPage>("album:$albumId") { YouTube.album(albumId).getOrThrow() }

    private suspend fun artistPage(artistId: String) =
        cached<ArtistPage>("artist:$artistId") { YouTube.artist(artistId).getOrThrow() }

    private suspend fun playlistPage(playlistId: String) =
        cached<PlaylistPage>("playlist:$playlistId") { YouTube.playlist(playlistId).getOrThrow() }

    private suspend fun browseResult(browseId: String, params: String?) =
        cached<BrowseResult>(browseCacheKey(browseId, params)) { YouTube.browse(browseId, params).getOrThrow() }

    private suspend fun searchSummary(query: String): SearchSummaryPage? =
        cached<SearchSummaryPage>("search:$query") { YouTube.searchSummary(query).getOrThrow() }
            ?.filterExplicit(hideExplicit())
            ?.filterVideoSongs(hideVideoSongs())
            ?.filterYoutubeShorts(hideYoutubeShorts())

    private fun browseCacheKey(browseId: String, params: String?) = "browse:$browseId:${params.orEmpty()}"

    // endregion

    // region Playback

    private suspend fun playMediaId(mediaId: String): MediaItemsWithStartPosition? {
        if ('/' !in mediaId) {
            val isTrack = YOUTUBE_VIDEO_ID.matches(mediaId) || knownSongs.get(mediaId) != null ||
                database.song(mediaId).first() != null
            return if (isTrack) playRadio(mediaId) else null
        }
        val path = mediaId.split("/")
        val id = path.getOrNull(1) ?: return null
        val target = path.getOrNull(2)
        val shuffle = target == MusicService.SHUFFLE_ACTION
        val songId = target?.takeUnless { shuffle }

        return when (path[0]) {
            MusicService.RADIO -> playRadio(id)

            MusicService.HOME ->
                when {
                    id == QUICK_PICKS_ID -> {
                        val seen = recentSongs().first().mapTo(mutableSetOf()) { it.id }
                        val (picks, _) = localHomeSongs(seen)
                        playSongs(str(R.string.auto_discovery_radio), picks, null)
                    }
                    id.startsWith("RD") -> {
                        val endpoint = cachedMix(id)?.playEndpoint ?: WatchEndpoint(playlistId = id)
                        startQueue(YouTubeQueue(endpoint), null)
                    }
                    else -> null
                }

            MusicService.SONG -> playSongs(str(R.string.songs), database.songsByCreateDateAsc().first(), id)

            MusicService.ARTIST -> playSongs(
                database.artist(id).first()?.artist?.name,
                database.artistSongsByCreateDateAsc(id).first(),
                songId,
                shuffle,
            )

            MusicService.ALBUM -> playSongs(
                database.album(id).first()?.album?.title,
                database.albumSongs(id).first(),
                songId,
                shuffle,
            )

            MusicService.PLAYLIST -> playSongs(localPlaylistTitle(id), localPlaylistSongs(id), songId, shuffle)

            MusicService.SEARCH -> {
                val query = Uri.decode(id)
                playSongs(query, searchLocalSongs(query), songId)
            }

            MusicService.YOUTUBE_ALBUM -> playYoutubeAlbum(id, songId, shuffle)

            MusicService.YOUTUBE_PLAYLIST -> playYoutubePlaylist(id, songId, shuffle)

            MusicService.YOUTUBE_ARTIST -> playYoutubeArtist(id, target)

            else -> null
        }
    }

    private suspend fun playFromSearch(query: String?): MediaItemsWithStartPosition? {
        val trimmedQuery = query?.trim().orEmpty()
        if (trimmedQuery.isEmpty()) {
            return playSongs(str(R.string.quick_picks), quickPicks(), null)
        }

        val topItem = searchSummary(trimmedQuery)?.summaries.orEmpty()
            .firstNotNullOfOrNull { it.items.firstOrNull() }
        val result = when (topItem) {
            is SongItem -> {
                knownSongs.put(topItem.id, topItem)
                playRadio(topItem.id)
            }
            is AlbumItem -> playYoutubeAlbum(topItem.browseId, null, false)
            is PlaylistItem -> playYoutubePlaylist(topItem.id, null, false)
            is ArtistItem -> (topItem.radioEndpoint ?: topItem.shuffleEndpoint)?.let {
                startQueue(YouTubeQueue(it), null)
            }
            null -> null
        }
        return result ?: playSongs(trimmedQuery, searchLocalSongs(trimmedQuery), null)
    }

    /**
     * Starts the tapped song immediately (so the player never keeps showing the previous track)
     * and fills in the rest of the radio once YouTube answers.
     */
    private suspend fun playRadio(songId: String): MediaItemsWithStartPosition? {
        val preload = knownSongs.get(songId)?.toMediaMetadata()
            ?: database.song(songId).first()?.toMediaMetadata()
        val queue = YouTubeQueue(WatchEndpoint(videoId = songId), preload)
        if (preload == null) return startQueue(queue, songId)

        withContext(Dispatchers.Main) {
            service.currentQueue = queue
            service.queueTitle = null
            service.radioChips.value = emptyList()
            service.automixItems.value = emptyList()
        }
        scope.launch { extendAroundPreload(queue, songId) }
        return MediaItemsWithStartPosition(listOf(preload.toMediaItem()), 0, C.TIME_UNSET)
    }

    private suspend fun extendAroundPreload(queue: Queue, songId: String) {
        val status = try {
            withContext(Dispatchers.IO) { queue.getInitialStatus() }
                .filterExplicit(hideExplicit())
                .filterVideoSongs(hideVideoSongs())
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            reportException(e)
            return
        }
        val items = status.items
        if (items.isEmpty()) return

        // The session applies the preload item only after onSetMediaItems has returned.
        val player = service.player
        val deadline = SystemClock.elapsedRealtime() + PRELOAD_APPLY_TIMEOUT_MS
        while (service.currentQueue === queue &&
            (player.mediaItemCount != 1 || player.currentMediaItem?.mediaId != songId)
        ) {
            if (SystemClock.elapsedRealtime() > deadline) return
            delay(PRELOAD_POLL_MS)
        }
        if (service.currentQueue !== queue) return

        status.title?.let { service.queueTitle = it }
        val index = items.indexOfFirst { it.mediaId == songId }
        if (index >= 0) {
            player.addMediaItems(0, items.subList(0, index))
            player.addMediaItems(items.subList(index + 1, items.size))
        } else {
            player.addMediaItems(items)
        }
    }

    private suspend fun playYoutubeAlbum(
        albumId: String,
        songId: String?,
        shuffle: Boolean,
    ): MediaItemsWithStartPosition? {
        val page = albumPage(albumId)
        return if (page != null) {
            playItems(page.album.title, page.songs.map { it.toMediaItem() }, songId, shuffle)
        } else {
            playSongs(
                database.album(albumId).first()?.album?.title,
                database.albumSongs(albumId).first(),
                songId,
                shuffle,
            )
        }
    }

    private suspend fun playYoutubePlaylist(
        playlistId: String,
        songId: String?,
        shuffle: Boolean,
    ): MediaItemsWithStartPosition? {
        val page = playlistPage(playlistId) ?: return null
        val songs = page.songs
            .filterExplicit(hideExplicit())
            .filterVideoSongs(hideVideoSongs())

        if (shuffle) {
            page.playlist.shuffleEndpoint?.let { endpoint ->
                startQueue(YouTubeQueue(endpoint), null)?.let { return it }
            }
            return playItems(page.playlist.title, songs.map { it.toMediaItem() }, null, shuffle = true)
        }

        return startQueue(
            YouTubePlaylistQueue(
                playlistId = playlistId,
                playlistTitle = page.playlist.title,
                initialSongs = songs,
                initialContinuation = page.songsContinuation,
                startIndex = songs.indexOfFirst { it.id == songId }.coerceAtLeast(0),
            ),
            songId,
        )
    }

    private suspend fun playYoutubeArtist(artistId: String, action: String?): MediaItemsWithStartPosition? {
        val artist = artistPage(artistId)?.artist ?: return null
        val endpoint = when (action) {
            MusicService.SHUFFLE_ACTION -> artist.shuffleEndpoint
            MusicService.RADIO_ACTION -> artist.radioEndpoint
            else -> null
        } ?: return null
        return startQueue(YouTubeQueue(endpoint), null)
    }

    private suspend fun playSongs(
        title: String?,
        songs: List<Song>,
        songId: String?,
        shuffle: Boolean = false,
    ) = playItems(title, songs.map { it.toMediaItem() }, songId, shuffle)

    private suspend fun playItems(
        title: String?,
        items: List<MediaItem>,
        songId: String?,
        shuffle: Boolean = false,
    ): MediaItemsWithStartPosition? {
        if (items.isEmpty()) return null
        val ordered = if (shuffle) items.shuffled() else items
        val startIndex = songId?.let { id -> ordered.indexOfFirst { it.mediaId == id } }?.takeIf { it >= 0 } ?: 0
        return startQueue(ListQueue(title = title, items = ordered, startIndex = startIndex), songId)
    }

    /**
     * Resolves the queue and registers it on the service so that auto-loading of further pages
     * (radio, playlist continuations) keeps working; the session itself applies the returned items.
     */
    private suspend fun startQueue(queue: Queue, targetId: String?): MediaItemsWithStartPosition? {
        val initialStatus = try {
            withContext(Dispatchers.IO) { queue.getInitialStatus() }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            reportException(e)
            return null
        }
        val status = initialStatus.filterExplicit(hideExplicit()).filterVideoSongs(hideVideoSongs())

        if (status.items.isEmpty()) return null
        val startIndex = targetId
            ?.let { id -> status.items.indexOfFirst { it.mediaId == id } }
            ?.takeIf { it >= 0 }
            ?: status.mediaItemIndex.coerceIn(0, status.items.lastIndex)

        withContext(Dispatchers.Main) {
            service.currentQueue = queue
            service.queueTitle = status.title
            service.radioChips.value = emptyList()
            service.automixItems.value = emptyList()
        }
        return MediaItemsWithStartPosition(status.items, startIndex, C.TIME_UNSET)
    }

    // endregion

    // region getItem

    private suspend fun getMediaItem(mediaId: String): MediaItem? {
        if (mediaId == MusicService.ROOT) return rootMediaItem()
        if (mediaId == MusicService.RECENT_SEARCH) return recentSearchFolder()
        rootChildren().firstOrNull { it.mediaId == mediaId }?.let { return it }
        libraryChildren().firstOrNull { it.mediaId == mediaId }?.let { return it }

        if ('/' !in mediaId) {
            return knownSongs.get(mediaId)?.toPlayableItem(MusicService.RADIO)
                ?: database.song(mediaId).first()?.toPlayableItem(MusicService.RADIO)
        }

        val path = mediaId.split("/")
        val parentId = mediaId.substringBeforeLast("/")
        when (path.last()) {
            MusicService.SHUFFLE_ACTION -> if (path.size > 1) return shuffleMediaItem(parentId)
            MusicService.RADIO_ACTION -> if (path.size > 1) return radioActionMediaItem(parentId)
        }
        val id = path.getOrNull(1) ?: return null

        return when (path[0]) {
            MusicService.HOME -> if (id == QUICK_PICKS_ID) playAllQuickPicksItem() else cachedMix(id)?.mixMediaItem()
            MusicService.RECENT_SEARCH -> recentSearchMediaItem(Uri.decode(id))
            MusicService.RADIO -> (knownSongs.get(id)?.toPlayableItem(MusicService.RADIO)
                ?: database.song(id).first()?.toPlayableItem(MusicService.RADIO))
                ?.buildUpon()?.setMediaId(mediaId)?.build()
            MusicService.SONG, MusicService.SEARCH -> database.song(path.last()).first()?.toPlayableItem(parentId)
            MusicService.YOUTUBE_BROWSE -> {
                val browseId = Uri.decode(id)
                val params = Uri.decode(path.getOrNull(2).orEmpty()).ifEmpty { null }
                browsableMediaItem(
                    mediaId,
                    peek<BrowseResult>(browseCacheKey(browseId, params))?.title ?: str(R.string.mood_and_genres),
                    iconUri = drawableUri(R.drawable.discover_tune),
                    browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
                )
            }
            else -> if (path.size > 2) {
                knownSongs.get(path.last())?.toPlayableItem(parentId)
                    ?: database.song(path.last()).first()?.toPlayableItem(parentId)
            } else {
                collectionMediaItem(path[0], id)
            }
        }
    }

    private suspend fun collectionMediaItem(type: String, id: String): MediaItem? =
        when (type) {
            MusicService.ALBUM -> database.album(id).first()?.toBrowsableItem()
            MusicService.ARTIST -> database.artist(id).first()?.toBrowsableItem()
            MusicService.PLAYLIST -> when (id) {
                PlaylistEntity.LIKED_PLAYLIST_ID -> likedSongsMediaItem(database.likedSongsCount().first())
                PlaylistEntity.DOWNLOADED_PLAYLIST_ID -> downloadedSongsMediaItem(downloadedCount())
                else -> database.playlist(id).first()?.toBrowsableItem()
            }
            MusicService.YOUTUBE_ALBUM -> peek<AlbumPage>("album:$id")?.album?.toAutoMediaItem(null)
                ?: database.album(id).first()?.toBrowsableItem()
                ?: stubMediaItem("${MusicService.YOUTUBE_ALBUM}/$id", MediaMetadata.MEDIA_TYPE_ALBUM)
            MusicService.YOUTUBE_ARTIST -> peek<ArtistPage>("artist:$id")?.artist?.toAutoMediaItem(null)
                ?: stubMediaItem("${MusicService.YOUTUBE_ARTIST}/$id", MediaMetadata.MEDIA_TYPE_ARTIST)
            MusicService.YOUTUBE_PLAYLIST -> peek<PlaylistPage>("playlist:$id")?.playlist?.toAutoMediaItem(null)
                ?: stubMediaItem("${MusicService.YOUTUBE_PLAYLIST}/$id", MediaMetadata.MEDIA_TYPE_PLAYLIST)
            else -> null
        }

    private fun stubMediaItem(mediaId: String, mediaType: Int) = browsableMediaItem(
        mediaId,
        mediaId.substringAfterLast("/"),
        subtitle = "YouTube Music",
        mediaType = mediaType,
    )

    // endregion

    // region Item builders

    private fun YTItem.toAutoMediaItem(groupTitle: String?): MediaItem =
        when (this) {
            is SongItem -> toPlayableItem(MusicService.RADIO, groupTitle)

            is AlbumItem -> browsableMediaItem(
                "${MusicService.YOUTUBE_ALBUM}/$browseId",
                title,
                subtitle = artists?.joinToString { it.name }?.ifEmpty { null } ?: year?.toString(),
                iconUri = artwork(thumbnail),
                mediaType = MediaMetadata.MEDIA_TYPE_ALBUM,
                groupTitle = groupTitle,
            )

            is PlaylistItem -> browsableMediaItem(
                "${MusicService.YOUTUBE_PLAYLIST}/$id",
                title,
                subtitle = author?.name ?: songCountText,
                iconUri = artwork(thumbnail),
                mediaType = MediaMetadata.MEDIA_TYPE_PLAYLIST,
                groupTitle = groupTitle,
            )

            is ArtistItem -> browsableMediaItem(
                "${MusicService.YOUTUBE_ARTIST}/$id",
                title,
                subtitle = subtext,
                iconUri = artwork(thumbnail),
                mediaType = MediaMetadata.MEDIA_TYPE_ARTIST,
                browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
                groupTitle = groupTitle,
            )
        }

    private fun SongItem.toPlayableItem(parentId: String, groupTitle: String? = null): MediaItem {
        knownSongs.put(id, this)
        return playableMediaItem(
            songMediaId(parentId, id),
            title,
            artists.joinToString { it.name },
            artwork(thumbnail),
            groupTitle,
        )
    }

    private fun Song.toPlayableItem(parentId: String, groupTitle: String? = null) = playableMediaItem(
        songMediaId(parentId, id),
        song.title,
        artists.joinToString { it.name },
        artwork(song.thumbnailUrl),
        groupTitle,
    )

    // Radio items have the same ID as the player; other songs retain the path used to build their queue.
    private fun songMediaId(parentId: String, id: String) =
        if (parentId == MusicService.RADIO) id else "$parentId/$id"

    private fun albumMediaId(id: String) =
        if (id.startsWith(YOUTUBE_ALBUM_PREFIX)) "${MusicService.YOUTUBE_ALBUM}/$id" else "${MusicService.ALBUM}/$id"

    private fun Album.toBrowsableItem(groupTitle: String? = null) = browsableMediaItem(
        albumMediaId(id),
        album.title,
        subtitle = artists.joinToString { it.name },
        iconUri = artwork(album.thumbnailUrl),
        mediaType = MediaMetadata.MEDIA_TYPE_ALBUM,
        groupTitle = groupTitle,
    )

    private fun Artist.toBrowsableItem(groupTitle: String? = null) = browsableMediaItem(
        if (artist.isYouTubeArtist) "${MusicService.YOUTUBE_ARTIST}/$id" else "${MusicService.ARTIST}/$id",
        artist.name,
        subtitle = context.resources.getQuantityString(R.plurals.n_song, songCount, songCount),
        iconUri = artwork(artist.thumbnailUrl),
        mediaType = MediaMetadata.MEDIA_TYPE_ARTIST,
        browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
        groupTitle = groupTitle,
    )

    private fun Playlist.toBrowsableItem() = browsableMediaItem(
        "${MusicService.PLAYLIST}/$id",
        playlist.name,
        subtitle = context.resources.getQuantityString(R.plurals.n_song, songCount, songCount),
        iconUri = artwork(thumbnails.firstOrNull()) ?: drawableUri(R.drawable.queue_music),
        mediaType = MediaMetadata.MEDIA_TYPE_PLAYLIST,
    )

    private fun likedSongsMediaItem(songCount: Int) = browsableMediaItem(
        "${MusicService.PLAYLIST}/${PlaylistEntity.LIKED_PLAYLIST_ID}",
        str(R.string.liked_songs),
        subtitle = context.resources.getQuantityString(R.plurals.n_song, songCount, songCount),
        iconUri = drawableUri(R.drawable.favorite),
        mediaType = MediaMetadata.MEDIA_TYPE_PLAYLIST,
    )

    private fun downloadedSongsMediaItem(songCount: Int) = browsableMediaItem(
        "${MusicService.PLAYLIST}/${PlaylistEntity.DOWNLOADED_PLAYLIST_ID}",
        str(R.string.downloaded_songs),
        subtitle = context.resources.getQuantityString(R.plurals.n_song, songCount, songCount),
        iconUri = drawableUri(R.drawable.download),
        mediaType = MediaMetadata.MEDIA_TYPE_PLAYLIST,
    )

    private fun recentSearchFolder() = browsableMediaItem(
        MusicService.RECENT_SEARCH,
        str(R.string.recent_searches),
        iconUri = drawableUri(R.drawable.search),
        browsableStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM,
    )

    private fun recentSearchMediaItem(query: String) = browsableMediaItem(
        "${MusicService.RECENT_SEARCH}/${Uri.encode(query)}",
        query,
        iconUri = drawableUri(R.drawable.search),
        singleItemStyle = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM,
    )

    private fun browseMediaId(browseId: String, params: String?) =
        "${MusicService.YOUTUBE_BROWSE}/${Uri.encode(browseId)}/${Uri.encode(params.orEmpty())}"

    private fun playAllQuickPicksItem() = playableMediaItem(
        "${MusicService.HOME}/$QUICK_PICKS_ID",
        str(R.string.play_all),
        str(R.string.quick_picks),
        drawableUri(R.drawable.play),
        str(R.string.auto_discovery_radio),
    )

    private fun shuffleMediaItem(parentId: String) = playableMediaItem(
        "$parentId/${MusicService.SHUFFLE_ACTION}",
        str(R.string.shuffle),
        null,
        drawableUri(R.drawable.shuffle),
    )

    private fun radioActionMediaItem(parentId: String) = playableMediaItem(
        "$parentId/${MusicService.RADIO_ACTION}",
        str(R.string.start_radio),
        null,
        drawableUri(R.drawable.radio),
    )

    private fun withShuffle(parentId: String, items: List<MediaItem>) =
        if (items.isEmpty()) items else listOf(shuffleMediaItem(parentId)) + items

    private fun browsableMediaItem(
        id: String,
        title: String,
        subtitle: String? = null,
        iconUri: Uri? = null,
        mediaType: Int = MediaMetadata.MEDIA_TYPE_FOLDER_MIXED,
        browsableStyle: Int = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM,
        playableStyle: Int = MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM,
        singleItemStyle: Int? = null,
        groupTitle: String? = null,
    ) = MediaItem
        .Builder()
        .setMediaId(id)
        .setMediaMetadata(
            MediaMetadata
                .Builder()
                .setTitle(title)
                .setSubtitle(subtitle)
                .setArtist(subtitle)
                .setArtworkUri(iconUri)
                .setIsPlayable(false)
                .setIsBrowsable(true)
                .setMediaType(mediaType)
                .setExtras(
                    itemExtras(
                        browsableStyle = browsableStyle,
                        playableStyle = playableStyle,
                        singleItemStyle = singleItemStyle,
                        groupTitle = groupTitle,
                    ),
                )
                .build(),
        ).build()

    private fun playableMediaItem(
        id: String,
        title: String,
        subtitle: String?,
        artworkUri: Uri?,
        groupTitle: String? = null,
    ) = MediaItem
        .Builder()
        .setMediaId(id)
        .setMediaMetadata(
            MediaMetadata
                .Builder()
                .setTitle(title)
                .setSubtitle(subtitle)
                .setArtist(subtitle)
                .setArtworkUri(artworkUri)
                .setIsPlayable(true)
                .setIsBrowsable(false)
                .setMediaType(MediaMetadata.MEDIA_TYPE_MUSIC)
                .setExtras(itemExtras(groupTitle = groupTitle))
                .build(),
        ).build()

    private fun itemExtras(
        browsableStyle: Int? = null,
        playableStyle: Int? = null,
        singleItemStyle: Int? = null,
        groupTitle: String? = null,
    ) = Bundle().apply {
        browsableStyle?.let { putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_BROWSABLE, it) }
        playableStyle?.let { putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_PLAYABLE, it) }
        singleItemStyle?.let { putInt(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_SINGLE_ITEM, it) }
        groupTitle?.let { putString(MediaConstants.EXTRAS_KEY_CONTENT_STYLE_GROUP_TITLE, it) }
    }

    // Android Auto only loads browse artwork from content:// or android.resource:// URIs.
    private fun artwork(url: String?): Uri? =
        url?.takeIf { it.isNotBlank() }?.let { AutoArtworkProvider.artworkUri(context, it.resize(ARTWORK_SIZE, ARTWORK_SIZE)) }

    private fun drawableUri(
        @DrawableRes id: Int,
    ) = Uri
        .Builder()
        .scheme(ContentResolver.SCHEME_ANDROID_RESOURCE)
        .authority(context.resources.getResourcePackageName(id))
        .appendPath(context.resources.getResourceTypeName(id))
        .appendPath(context.resources.getResourceEntryName(id))
        .build()

    private fun str(@StringRes id: Int) = context.getString(id)

    private fun MediaLibraryService.LibraryParams?.withContentStyleHints(): MediaLibraryService.LibraryParams {
        val extras = Bundle(this?.extras ?: Bundle()).apply {
            putInt(
                MediaConstants.EXTRAS_KEY_CONTENT_STYLE_BROWSABLE,
                MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_GRID_ITEM,
            )
            putInt(
                MediaConstants.EXTRAS_KEY_CONTENT_STYLE_PLAYABLE,
                MediaConstants.EXTRAS_VALUE_CONTENT_STYLE_LIST_ITEM,
            )
        }

        return MediaLibraryService.LibraryParams.Builder()
            .setOffline(this?.isOffline ?: false)
            .setRecent(this?.isRecent ?: false)
            .setSuggested(this?.isSuggested ?: false)
            .setExtras(extras)
            .build()
    }

    // endregion

    // region Helpers

    private suspend fun hideExplicit() = context.dataStore.getAsync(HideExplicitKey, false)

    private suspend fun hideVideoSongs() = context.dataStore.getAsync(HideVideoSongsKey, false)

    private suspend fun hideYoutubeShorts() = context.dataStore.getAsync(HideYoutubeShortsKey, false)

    /**
     * Returns the cached value for [key], loading it when missing or older than [CACHE_TTL_MS].
     * Failed or empty (null) loads are never cached and fall back to the previous value.
     */
    @Suppress("UNCHECKED_CAST")
    private suspend fun <T : Any> cached(key: String, load: suspend () -> T?): T? {
        val lock = cacheLocks.getOrPut(key) { Mutex() }
        return lock.withLock {
            val entry = cache.get(key)
            if (entry != null && SystemClock.elapsedRealtime() - entry.loadedAt < CACHE_TTL_MS) {
                return@withLock entry.value as T
            }
            val loaded = try {
                withContext(Dispatchers.IO) { load() }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                reportException(e)
                null
            }
            if (loaded != null) {
                cache.put(key, CachedValue(loaded, SystemClock.elapsedRealtime()))
                loaded
            } else {
                entry?.value as T?
            }
        }
    }

    private inline fun <reified T : Any> peek(key: String): T? = cache.get(key)?.value as? T

    private fun <T> List<T>.paginate(page: Int, pageSize: Int): List<T> {
        if (page < 0 || pageSize < 1 || isEmpty()) return emptyList()
        if (pageSize == Int.MAX_VALUE) return this

        val fromIndex = page.toLong() * pageSize
        if (fromIndex >= size) return emptyList()

        return subList(fromIndex.toInt(), minOf(fromIndex.toInt() + pageSize, size))
    }

    // endregion

    private companion object {
        const val PLAYING_INDICATOR_KEY = "androidx.car.app.mediaextensions.KEY_TINTABLE_INDICATOR_ICON_URI_LIST"
        val YOUTUBE_VIDEO_ID = Regex("[A-Za-z0-9_-]{11}")
        const val QUICK_PICKS_ID = "quick_picks"
        const val QUICK_PICKS_SIZE = 20
        const val YOUTUBE_ALBUM_PREFIX = "MPREb"
        const val HOME_CONTINUATIONS = 2
        const val HOME_TIMEOUT_MS = 3500L
        const val RECENT_ALBUMS_SIZE = 6
        const val RECENT_SONGS_SIZE = 30
        const val KNOWN_SONGS_SIZE = 500
        const val PRELOAD_APPLY_TIMEOUT_MS = 5_000L
        const val PRELOAD_POLL_MS = 50L
        const val SEARCH_SAVE_DELAY_MS = 3_000L
        const val SEARCH_SESSION_MS = 60_000L
        const val ARTWORK_PREFETCH_TIMEOUT_MS = 1_000L
        const val EXPLORE_GROUP_SIZE = 12
        const val MOODS_SIZE = 40
        const val CHARTS_GROUP_SIZE = 12
        const val BROWSE_GROUP_SIZE = 12
        const val ARTIST_GROUP_SIZE = 10
        const val SEARCH_GROUP_SIZE = 8
        const val MAX_PLAYLIST_SONGS = 100
        const val ARTWORK_SIZE = 544
        const val CACHE_SIZE = 64
        const val CACHE_TTL_MS = 10 * 60 * 1000L
    }
}

private const val HOME_GROUP_SIZE = 4

internal fun <T> List<T>.homeSelection(
    seen: MutableSet<String>,
    limit: Int = HOME_GROUP_SIZE,
    id: (T) -> String,
): List<T> = asSequence().filter { seen.add(id(it)) }.take(limit).toList()
