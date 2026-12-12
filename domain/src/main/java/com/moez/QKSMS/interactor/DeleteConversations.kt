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
package dev.octoshrimpy.quik.interactor

import dev.octoshrimpy.quik.manager.NotificationManager
import dev.octoshrimpy.quik.repository.ConversationRepository
import io.reactivex.Flowable
import timber.log.Timber
import javax.inject.Inject

class DeleteConversations @Inject constructor(
    private val conversationRepo: ConversationRepository,
    private val notificationManager: NotificationManager,
    private val updateBadge: UpdateBadge
) : Interactor<List<Long>>() {

    override fun buildObservable(params: List<Long>): Flowable<*> {
        return Flowable.just(params.toLongArray())
                .doOnNext { threadIds -> conversationRepo.deleteConversations(*threadIds) }
                // Safety net: recompute lastMessage from remaining non-deleted messages. This
                // keeps the conversation hidden if deleteConversations missed it on a stale
                // Realm snapshot, and correctly unhides it if a new message arrived mid-delete.
                // Only the delete call above may report failure: once it committed, a preview
                // or notification refresh error must not make the UI restore the conversation
                // and cancel its durable trash journal.
                .doOnNext { threadIds ->
                    try {
                        conversationRepo.updateConversations(threadIds.toList())
                    } catch (error: Exception) {
                        Timber.e(error, "Unable to refresh conversations after deleting them")
                    }
                }
                .doOnNext { threadIds ->
                    try {
                        threadIds.forEach(notificationManager::update)
                    } catch (error: Exception) {
                        Timber.e(error, "Unable to refresh notifications after deleting")
                    }
                }
                .flatMap { updateBadge.buildObservable(Unit).onErrorResumeNext(Flowable.empty()) }
    }

}