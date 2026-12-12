/*
 * Copyright (C) 2017 Moez Bhatti <moez.bhatti@gmail.com>
 *
 * This file is part of QKSMS.
 *
 * QKSMS is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * QKSMS is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with QKSMS.  If not, see <http://www.gnu.org/licenses/>.
 */
package dev.octoshrimpy.quik.model

import io.realm.RealmList
import io.realm.RealmObject
import io.realm.annotations.Ignore
import io.realm.annotations.PrimaryKey

open class Contact(
    @PrimaryKey var lookupKey: String = "",
    var numbers: RealmList<PhoneNumber> = RealmList(),
    var name: String = "",
    var photoUri: String? = null,
    var starred: Boolean = false,
    var lastUpdate: Long = 0
) : RealmObject() {

    /**
     * The provider's id for the contact this row belongs to. It is only needed while rebuilding
     * the contact cache from a provider cursor, so it is not persisted.
     *
     * LOOKUP_KEY is a navigation hint, not a reliable identity: after some Android device
     * transfers it can be blank or shared by unrelated contacts. Grouping primary-keyed Contact
     * objects by it merged every one of those contacts into a single row that owned all of their
     * phone numbers, which displayed one name on every conversation.
     */
    @Ignore
    var contactId: Long = 0

    fun getDefaultNumber(): PhoneNumber? = numbers.find { number -> number.isDefault }

    companion object {
        const val SYNTHETIC_LOOKUP_KEY_PREFIX = "foxhole-contact:"

        fun syntheticLookupKey(contactId: Long): String =
            SYNTHETIC_LOOKUP_KEY_PREFIX + contactId

        /**
         * Returns the provider contact id encoded in a synthetic key, or null for a real
         * LOOKUP_KEY. Used to reopen a contact whose provider lookup key was unusable.
         */
        fun contactIdFromLookupKey(lookupKey: String?): Long? = lookupKey
            ?.takeIf { key -> key.startsWith(SYNTHETIC_LOOKUP_KEY_PREFIX) }
            ?.removePrefix(SYNTHETIC_LOOKUP_KEY_PREFIX)
            ?.substringBefore(':')
            ?.toLongOrNull()
            ?.takeIf { contactId -> contactId > 0 }
    }

}
