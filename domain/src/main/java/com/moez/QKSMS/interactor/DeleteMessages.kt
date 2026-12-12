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
import dev.octoshrimpy.quik.repository.MessageRepository
import io.reactivex.Flowable
import timber.log.Timber
import javax.inject.Inject

// Soft-deletes (trashes) messages rather than removing them outright - see PurgeTrashService
// for the actual permanent delete after the retention window.
class DeleteMessages @Inject constructor(
    private val conversationRepo: ConversationRepository,
    private val messageRepo: MessageRepository,
    private val notificationManager: NotificationManager,
    private val updateBadge: UpdateBadge
) : Interactor<DeleteMessages.Params>() {

    data class Params(val messageIds: List<Long>, val threadId: Long)

    override fun buildObservable(params: Params): Flowable<*> {
        return Flowable.just(params.messageIds)
            .doOnNext { messageIds ->
                // Only this call decides whether the delete succeeded. Once the messages are
                // trashed, a notification/conversation refresh failure must not report the
                // delete as failed: the UI would restore the bubbles even though the durable
                // trash journal is already protecting them.
                messageRepo.trashMessages(messageIds)

                try {
                    conversationRepo.updateConversations(listOf(params.threadId))
                } catch (error: Exception) {
                    Timber.e(error, "Unable to refresh conversation after trashing messages")
                }

                try {
                    notificationManager.update(params.threadId)
                } catch (error: Exception) {
                    Timber.e(error, "Unable to refresh notification after trashing messages")
                }
            }
            // The messages are already durably trashed. A badge refresh failure must not
            // travel back to the UI as a failed delete and un-hide them.
            .flatMap { updateBadge.buildObservable(Unit).onErrorResumeNext(Flowable.empty()) }
    }

}