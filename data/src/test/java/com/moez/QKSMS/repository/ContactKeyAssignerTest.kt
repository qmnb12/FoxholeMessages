/*
 * Copyright (C) 2026 Foxhole Messages
 *
 * This file is part of Foxhole Messages.
 *
 * Foxhole Messages is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * Foxhole Messages is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with Foxhole Messages.  If not, see <http://www.gnu.org/licenses/>.
 */
package dev.octoshrimpy.quik.repository

import dev.octoshrimpy.quik.model.Contact
import org.junit.Assert.assertEquals
import org.junit.Test

class ContactKeyAssignerTest {

    @Test
    fun `blank or missing lookup keys get one unique synthetic key per contact`() {
        val keys = ContactKeyAssigner.assign(
            contactIds = listOf(11L, 22L),
            rawLookupKeys = listOf("", null)
        )

        assertEquals(listOf("foxhole-contact:11", "foxhole-contact:22"), keys)
        assertEquals(2, keys.toSet().size)
    }

    @Test
    fun `a duplicated provider key is replaced for every colliding contact`() {
        val keys = ContactKeyAssigner.assign(
            contactIds = listOf(11L, 22L, 33L),
            rawLookupKeys = listOf("shared", "shared", "unique")
        )

        assertEquals("foxhole-contact:11", keys[0])
        assertEquals("foxhole-contact:22", keys[1])
        assertEquals("unique", keys[2])
        assertEquals(3, keys.toSet().size)
    }

    @Test
    fun `unique provider keys are preserved`() {
        val keys = ContactKeyAssigner.assign(
            contactIds = listOf(11L, 22L),
            rawLookupKeys = listOf("alice", "bob")
        )

        assertEquals(listOf("alice", "bob"), keys)
    }

    @Test
    fun `a generated key never overwrites a real key that looks synthetic`() {
        // Contact 22 legitimately reports the same text as contact 11's fallback key would be.
        val realKey = Contact.syntheticLookupKey(11)
        val keys = ContactKeyAssigner.assign(
            contactIds = listOf(11L, 22L),
            rawLookupKeys = listOf(null, realKey)
        )

        assertEquals(listOf("foxhole-contact:11:1", realKey), keys)
        assertEquals(2, keys.toSet().size)
    }
}
