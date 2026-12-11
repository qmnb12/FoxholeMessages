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
package dev.octoshrimpy.quik.feature.conversations

import android.content.Context
import android.content.res.ColorStateList
import android.graphics.Typeface
import android.view.LayoutInflater
import android.view.View
import android.view.ViewGroup
import androidx.core.text.buildSpannedString
import androidx.core.view.isVisible
import androidx.recyclerview.widget.RecyclerView
import dev.octoshrimpy.quik.R
import dev.octoshrimpy.quik.common.Navigator
import dev.octoshrimpy.quik.common.base.QkBindingViewHolder
import dev.octoshrimpy.quik.common.base.QkRealmAdapter
import dev.octoshrimpy.quik.common.util.Colors
import dev.octoshrimpy.quik.common.util.DateFormatter
import dev.octoshrimpy.quik.common.util.extensions.resolveThemeColor
import dev.octoshrimpy.quik.databinding.ConversationListItemBinding
import dev.octoshrimpy.quik.model.Conversation
import dev.octoshrimpy.quik.repository.MessageRepository
import dev.octoshrimpy.quik.util.PhoneNumberUtils
import io.reactivex.android.schedulers.AndroidSchedulers
import io.reactivex.disposables.CompositeDisposable
import io.realm.OrderedRealmCollection
import io.realm.RealmChangeListener
import io.realm.RealmResults
import javax.inject.Inject

class ConversationsAdapter @Inject constructor(
    private val colors: Colors,
    private val context: Context,
    private val dateFormatter: DateFormatter,
    private val messageRepo: MessageRepository,
    private val navigator: Navigator,
    private val phoneNumberUtils: PhoneNumberUtils
) : QkRealmAdapter<Conversation, QkBindingViewHolder<ConversationListItemBinding>>() {
    private val disposables = CompositeDisposable()

    // Optimistically hidden thread ids keep the inbox responsive while the background
    // soft-delete transaction waits for the current Realm write (a full sync can be running).
    private val pendingDeleteIds = LinkedHashSet<Long>()
    private var pendingDeleteObservedResults: RealmResults<Conversation>? = null

    private val pendingDeleteChangeListener =
        RealmChangeListener<RealmResults<Conversation>> { results ->
            if (pendingDeleteIds.isNotEmpty()) {
                val currentIds = HashSet<Long>(results.size)
                results.forEach { conversation -> currentIds.add(conversation.id) }

                if (pendingDeleteIds.removeAll { id -> id !in currentIds }) {
                    notifyDataSetChanged()
                }

                if (pendingDeleteIds.isEmpty()) {
                    observePendingDeleteResults(null)
                }
            }
        }

    private fun observePendingDeleteResults(results: RealmResults<Conversation>?) {
        if (pendingDeleteObservedResults === results) return

        pendingDeleteObservedResults?.removeChangeListener(pendingDeleteChangeListener)
        pendingDeleteObservedResults = results

        if (pendingDeleteIds.isNotEmpty()) {
            results?.addChangeListener(pendingDeleteChangeListener)
        } else {
            pendingDeleteObservedResults = null
        }
    }

    override fun updateData(data: OrderedRealmCollection<Conversation>?) {
        super.updateData(data)
        observePendingDeleteResults(data as? RealmResults<Conversation>)
    }

    fun hidePendingDelete(threadIds: Collection<Long>) {
        if (pendingDeleteIds.addAll(threadIds)) {
            observePendingDeleteResults(data as? RealmResults<Conversation>)
            notifyDataSetChanged()
        }
    }

    fun restorePendingDelete(threadIds: Collection<Long>) {
        if (pendingDeleteIds.removeAll(threadIds.toSet())) {
            if (pendingDeleteIds.isEmpty()) observePendingDeleteResults(null)
            notifyDataSetChanged()
        }
    }

    fun confirmPendingDelete(threadIds: Collection<Long>) {
        if (pendingDeleteIds.removeAll(threadIds.toSet())) {
            if (pendingDeleteIds.isEmpty()) observePendingDeleteResults(null)
            notifyDataSetChanged()
        }
    }

    var hasScheduledConversation: Set<Long> = emptySet()
        set(value) {
            if (field == value) return
            field = value
            notifyDataSetChanged()
        }

    init {
        // This is how we access the threadId for the swipe actions
        setHasStableIds(true)

        // Rebind immediately when a thread enters/leaves the optimistic read state.
        disposables.add(
            messageRepo.readStateChanges
                .observeOn(AndroidSchedulers.mainThread())
                .subscribe(
                    { notifyDataSetChanged() },
                    { error -> android.util.Log.e("ConversationsAdapter", "Failed to refresh read state", error) }
                )
        )
    }

    override fun onCreateViewHolder(parent: ViewGroup, viewType: Int): QkBindingViewHolder<ConversationListItemBinding> {
        val layoutInflater = LayoutInflater.from(parent.context)
        val binding = ConversationListItemBinding.inflate(layoutInflater, parent, false)

        if (viewType == 1) {
            val textColorPrimary = parent.context.resolveThemeColor(android.R.attr.textColorPrimary)

            binding.title.setTypeface(binding.title.typeface, Typeface.BOLD)

            binding.snippet.setTypeface(binding.snippet.typeface, Typeface.BOLD)
            binding.snippet.setTextColor(textColorPrimary)
            binding.snippet.maxLines = 5

            binding.unread.isVisible = true

            binding.date.setTypeface(binding.date.typeface, Typeface.BOLD)
            binding.date.setTextColor(textColorPrimary)
        }

        return QkBindingViewHolder(binding).apply {
            binding.root.setOnClickListener {
                val conversation = getItem(adapterPosition) ?: return@setOnClickListener
                when (toggleSelection(conversation.id, false)) {
                    true -> binding.root.isActivated = isSelected(conversation.id)
                    false -> navigator.showConversation(conversation.id)
                }
            }
            binding.root.setOnLongClickListener {
                val conversation = getItem(adapterPosition) ?: return@setOnLongClickListener true
                toggleSelection(conversation.id)
                binding.root.isActivated = isSelected(conversation.id)
                true
            }
        }
    }

    override fun onBindViewHolder(holder: QkBindingViewHolder<ConversationListItemBinding>, position: Int) {
        val conversation = getItem(position) ?: return
        val binding = holder.binding

        holder.itemView.visibility =
            if (conversation.id in pendingDeleteIds) View.GONE else View.VISIBLE

        // If the last message wasn't incoming, then the colour doesn't really matter anyway
        val lastMessage = conversation.lastMessage
        val recipient = when {
            conversation.recipients.size == 1 || lastMessage == null -> conversation.recipients.firstOrNull()
            else -> conversation.recipients.find { recipient ->
                phoneNumberUtils.compare(recipient.address, lastMessage.address)
            }
        }
        val theme = colors.theme(recipient).theme

        holder.itemView.isActivated = isSelected(conversation.id)

        binding.avatars.recipients = conversation.recipients
        binding.title.collapseEnabled = conversation.recipients.size > 1
        binding.title.text = buildSpannedString {
            append(conversation.getTitle())
        }
        binding.date.text = conversation.date.takeIf { it > 0 }?.let(dateFormatter::getConversationTimestamp)
        binding.snippet.text = when {
            conversation.draft.isNotEmpty() -> context.getString(R.string.main_sender_draft, conversation.draft)
            conversation.me -> context.getString(R.string.main_sender_you, conversation.snippet)
            else -> conversation.snippet
        }

        val unread = conversation.unread && !messageRepo.isReadPending(conversation.id)

        // RecyclerView reuses holders; explicitly restore style after a draft row is rebound.
        val snippetStyle = when {
            conversation.draft.isNotEmpty() -> Typeface.ITALIC
            unread -> Typeface.BOLD
            else -> Typeface.NORMAL
        }
        binding.snippet.setTypeface(binding.snippet.typeface, snippetStyle)

        binding.scheduled.isVisible = conversation.id in hasScheduledConversation

        binding.pinned.isVisible = conversation.pinned

        // unread is now a numeric badge (a QkTextView, not an ImageView) rather than a plain
        // dot, so it needs the theme colour on its background drawable specifically - the
        // generic TextView.setTint() extension tints the foreground instead, which would be a
        // silent no-op here since this view has no foreground drawable set.
        binding.unread.backgroundTintList = ColorStateList.valueOf(theme)
        binding.unread.isVisible = unread
        if (unread) {
            binding.unread.text = messageRepo.getUnreadCountForConversation(conversation.id).toString()
        }
    }

    override fun getItemId(position: Int): Long {
        return getItem(position)?.id ?: -1
    }

    override fun getItemViewType(position: Int): Int {
        val conversation = getItem(position) ?: return 0
        return if (conversation.unread && !messageRepo.isReadPending(conversation.id)) 1 else 0
    }

    override fun onDetachedFromRecyclerView(recyclerView: RecyclerView) {
        super.onDetachedFromRecyclerView(recyclerView)
        disposables.clear()
    }


}
