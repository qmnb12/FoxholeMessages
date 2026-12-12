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

/**
 * Assigns a unique Realm primary key to every provider contact row.
 *
 * LOOKUP_KEY is only a navigation hint. It can be missing or shared by unrelated contacts after
 * some Android device transfers; using it as the grouping/primary key merged every one of those
 * contacts into a single object that owned all of their numbers. A real key is preserved when it
 * is non-blank and unique in the batch, otherwise an id-based synthetic key is used.
 */
internal object ContactKeyAssigner {

    fun assign(contactIds: List<Long>, rawLookupKeys: List<String?>): List<String> {
        require(contactIds.size == rawLookupKeys.size) {
            "contactIds and rawLookupKeys must have the same size"
        }

        val keyCounts = rawLookupKeys
            .filterNotNull()
            .filter { key -> key.isNotBlank() }
            .groupingBy { key -> key }
            .eachCount()

        // Reserve every real key before generating any synthetic one. Otherwise a synthetic key
        // that happens to match another contact's real key would claim it first and force the
        // real contact onto a fallback of its own.
        val realKeys = rawLookupKeys.map { key ->
            key?.takeIf { candidate -> candidate.isNotBlank() && keyCounts[candidate] == 1 }
        }
        val usedKeys = realKeys.filterNotNull().toHashSet()
        val assignedKeys = MutableList(contactIds.size) { "" }

        realKeys.forEachIndexed { index, key ->
            if (key != null) assignedKeys[index] = key
        }

        contactIds.indices.forEach { index ->
            if (assignedKeys[index].isEmpty()) {
                var suffix = 0
                var syntheticKey: String
                do {
                    syntheticKey = Contact.syntheticLookupKey(contactIds[index]) +
                            if (suffix == 0) "" else ":$suffix"
                    suffix++
                } while (!usedKeys.add(syntheticKey))
                assignedKeys[index] = syntheticKey
            }
        }

        return assignedKeys
    }

}
