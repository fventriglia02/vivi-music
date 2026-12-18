package com.music.vivi.playback

import org.junit.Assert.assertEquals
import org.junit.Test

class AutoHomeSelectionTest {
    @Test
    fun skipsRecentAndDuplicateSongsAndReservesOnlyVisibleChoices() {
        val seen = mutableSetOf("recent")
        val candidates = listOf("recent", "a", "a", "b", "c", "d", "e")

        assertEquals(listOf("a", "b", "c", "d"), candidates.homeSelection(seen) { it })
        assertEquals(emptyList<String>(), candidates.homeSelection(seen, 0) { it })
        assertEquals(listOf("e"), candidates.homeSelection(seen) { it })
    }
}
