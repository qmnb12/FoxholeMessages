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
package dev.octoshrimpy.quik.feature.main

import androidx.recyclerview.widget.ItemTouchHelper
import com.uber.autodispose.android.lifecycle.scope
import com.uber.autodispose.autoDisposable
import dev.octoshrimpy.quik.R
import dev.octoshrimpy.quik.common.ExternalNavigator
import dev.octoshrimpy.quik.common.Navigator
import dev.octoshrimpy.quik.common.base.QkViewModel
import dev.octoshrimpy.quik.extensions.asObservable
import dev.octoshrimpy.quik.extensions.mapNotNull
import dev.octoshrimpy.quik.feature.conversations.Tab
import dev.octoshrimpy.quik.interactor.DeleteConversations
import dev.octoshrimpy.quik.interactor.MarkAllSeen
import dev.octoshrimpy.quik.interactor.MarkArchived
import dev.octoshrimpy.quik.interactor.MarkPinned
import dev.octoshrimpy.quik.interactor.MarkRead
import dev.octoshrimpy.quik.interactor.MarkUnarchived
import dev.octoshrimpy.quik.interactor.MarkUnpinned
import dev.octoshrimpy.quik.interactor.MarkUnread
import dev.octoshrimpy.quik.interactor.MigratePreferences
import dev.octoshrimpy.quik.interactor.SpeakThreads
import dev.octoshrimpy.quik.interactor.SyncContacts
import dev.octoshrimpy.quik.interactor.SyncMessages
import dev.octoshrimpy.quik.listener.ContactAddedListener
import dev.octoshrimpy.quik.manager.BillingManager
import dev.octoshrimpy.quik.manager.ChangelogManager
import dev.octoshrimpy.quik.manager.PermissionManager
import dev.octoshrimpy.quik.manager.RatingManager
import dev.octoshrimpy.quik.model.Conversation
import dev.octoshrimpy.quik.model.EmojiSyncNeeded
import dev.octoshrimpy.quik.model.SearchResult
import dev.octoshrimpy.quik.model.SyncLog
import dev.octoshrimpy.quik.repository.ConversationRepository
import dev.octoshrimpy.quik.repository.EmojiReactionRepository
import dev.octoshrimpy.quik.repository.MessageRepository
import dev.octoshrimpy.quik.repository.ScheduledMessageRepository
import dev.octoshrimpy.quik.repository.SenderCategoryRuleRepository
import dev.octoshrimpy.quik.repository.SyncRepository
import dev.octoshrimpy.quik.util.Preferences
import io.reactivex.Observable
import io.reactivex.android.schedulers.AndroidSchedulers
import io.reactivex.rxkotlin.plusAssign
import io.reactivex.schedulers.Schedulers
import io.realm.Realm
import io.realm.RealmResults
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.launch
import timber.log.Timber
import java.util.Locale
import java.util.concurrent.TimeUnit
import javax.inject.Inject

class MainViewModel @Inject constructor(
    billingManager: BillingManager,
    contactAddedListener: ContactAddedListener,
    markAllSeen: MarkAllSeen,
    migratePreferences: MigratePreferences,
    syncRepository: SyncRepository,
    private val changelogManager: ChangelogManager,
    private val conversationRepo: ConversationRepository,
    private val messageRepo: MessageRepository,
    private val deleteConversations: DeleteConversations,
    private val markArchived: MarkArchived,
    private val markPinned: MarkPinned,
    private val markRead: MarkRead,
    private val markUnarchived: MarkUnarchived,
    private val markUnpinned: MarkUnpinned,
    private val markUnread: MarkUnread,
    private val scheduledMessageRepo: ScheduledMessageRepository,
    private val senderCategoryRuleRepo: SenderCategoryRuleRepository,
    private val speakThreads: SpeakThreads,
    private val navigator: Navigator,
    private val externalNavigator: ExternalNavigator,
    private val permissionManager: PermissionManager,
    private val prefs: Preferences,
    private val ratingManager: RatingManager,
    private val reactions: EmojiReactionRepository,
    private val syncContacts: SyncContacts,
    private val syncMessages: SyncMessages
) : QkViewModel<MainView, MainState>(
    MainState(
        page = Inbox(data = conversationRepo.getConversations(prefs.unreadAtTop.get())),
        tabData = buildTabData(conversationRepo, prefs.unreadAtTop.get()),
        starredMessages = messageRepo.getStarredMessages(),
        // Badge counts are loaded asynchronously in init so Realm count queries do not block
        // the main thread while the first screen is being created.
        tabUnreadCounts = emptyMap()
    )
) {
    companion object {
        // Bump to re-run the emoji reaction reparse once on every device's next launch
        private const val EMOJI_REPARSE_VERSION = 4

        // Bump to rebuild the contact cache once on existing installs after identity changes.
        // Version 1 is the CONTACT_ID-based rebuild that heals contacts merged by a broken
        // LOOKUP_KEY after an Android device transfer.
        private const val CONTACT_SYNC_VERSION = 1
    }

    private var lastArchivedThreadIds = listOf<Long>(0)
    @Volatile private var contactRepairStarted = false

    init {
        refreshTabUnreadCounts()

        disposables += deleteConversations
        disposables += markAllSeen
        disposables += markArchived
        disposables += markUnarchived
        disposables += migratePreferences
        disposables += syncContacts
        disposables += syncMessages

        // Conversation.unread is derived from lastMessage.read. Explicitly rebuild the visible
        // conversation results after local read/unread commits so Inbox rows and category badges
        // don't wait for an unrelated Conversation change or the next Activity resume.
        disposables += messageRepo.readStateChanges
            .observeOn(AndroidSchedulers.mainThread())
            .subscribe { threadIds ->
                newState {
                    val refreshedPage = when (page) {
                        is Inbox -> page.copy(
                            data = conversationRepo.getConversations(prefs.unreadAtTop.get())
                        )
                        is Archived -> page.copy(
                            data = conversationRepo.getConversations(prefs.unreadAtTop.get(), true)
                        )
                        else -> page
                    }
                    copy(
                        page = refreshedPage,
                        tabData = buildTabData(conversationRepo, prefs.unreadAtTop.get())
                    )
                }
                refreshTabUnreadCounts()
                Timber.d("Refreshed read state for conversations=$threadIds")
            }

        // Show the syncing UI
        disposables += syncRepository.syncProgress
                .sample(16, TimeUnit.MILLISECONDS)
                .distinctUntilChanged()
                .subscribe { syncing -> newState { copy(syncing = syncing) } }

        // Update the upgraded status
        disposables += billingManager.upgradeStatus
                .subscribe { upgraded -> newState { copy(upgraded = upgraded) } }

        // Show the rating UI
        disposables += ratingManager.shouldShowRating
                .subscribe { show -> newState { copy(showRating = show) } }

        // Fetch scheduled messages and assign it to hasScheduledMessage
        disposables += scheduledMessageRepo.getScheduledMessages()
            .asFlowable()
            .map { messages ->
                messages.map { it.conversationId }.toSet()
            }
            .subscribe { ids ->
                newState { copy(scheduledConversationIds = ids) }
            }

        // Migrate the preferences from 2.7.3
        migratePreferences.execute(Unit)


        // If we have all permissions and we've never run a sync, run a sync. This will be the case
        // when upgrading from 2.7.3, or if the app's data was cleared
        val lastSync = Realm.getDefaultInstance().use { realm -> realm.where(SyncLog::class.java)?.max("date") ?: 0 }
        if (lastSync == 0 && permissionManager.isDefaultSms() && permissionManager.hasReadSms() && permissionManager.hasContacts()) {
            syncMessages.execute(Unit)
        }

        // Older releases grouped contact-provider rows by LOOKUP_KEY. On some device transfers
        // that key is blank or shared, which merged unrelated contacts into one object that
        // owned every number and named every conversation the same. Rebuild the cache once so
        // existing installs heal without waiting for the user to edit a contact.
        rebuildContactsIfNeeded()

        // This is only used when we update to a version that newly supports emoji reactions.
        // Keep the owner Realm open until its async transaction callback runs, then close it on
        // the same thread that created it.
        val legacyEmojiSyncRealm = Realm.getDefaultInstance()
        try {
            legacyEmojiSyncRealm.executeTransactionAsync(
                { realm ->
                    val emojiSyncNeeded = realm.where(EmojiSyncNeeded::class.java).findFirst()
                    if (emojiSyncNeeded != null) {
                        reactions.deleteAndReparseAllEmojiReactions(realm) { /* No progress ui needed here */ }
                        emojiSyncNeeded.deleteFromRealm()
                    }
                },
                { legacyEmojiSyncRealm.close() },
                { error ->
                    legacyEmojiSyncRealm.close()
                    Timber.e(error, "Legacy emoji sync migration failed")
                }
            )
        } catch (error: Exception) {
            legacyEmojiSyncRealm.close()
            Timber.e(error, "Unable to schedule legacy emoji sync migration")
        }

        // The EmojiSyncNeeded row above is created by a schema migration, so it only ever fires
        // once per install and can't be used again. This re-runs the same reparse when
        // EMOJI_REPARSE_VERSION is bumped, to recover reaction messages that were received while
        // recognition wasn't working and are now sitting in threads as plain text.
        if (prefs.emojiReparseVersion.get() < EMOJI_REPARSE_VERSION) {
            Timber.i("Emoji reparse requested")
            val emojiReparseRealm = Realm.getDefaultInstance()
            try {
                emojiReparseRealm.executeTransactionAsync(
                    { realm ->
                        reactions.deleteAndReparseAllEmojiReactions(realm) { /* No progress ui needed here */ }
                    },
                    {
                        emojiReparseRealm.close()
                        prefs.emojiReparseVersion.set(EMOJI_REPARSE_VERSION)
                        Timber.i("Emoji reparse finished")
                    },
                    { error ->
                        emojiReparseRealm.close()
                        Timber.e(error, "Emoji reparse failed")
                    }
                )
            } catch (error: Exception) {
                emojiReparseRealm.close()
                Timber.e(error, "Unable to schedule emoji reparse")
            }
        }

        // Sync contacts when we detect a change
        if (permissionManager.hasContacts()) {
            disposables += contactAddedListener.listen()
                    .debounce(1, TimeUnit.SECONDS)
                    .subscribeOn(Schedulers.io())
                    .subscribe { syncContacts.execute(Unit) }
        }

        ratingManager.addSession()
        markAllSeen.execute(Unit)
    }

    /**
     * Rebuilds the contact cache once per [CONTACT_SYNC_VERSION]. The sync itself updates every
     * recipient's contact link, so a successful run also refreshes all conversation names.
     */
    @Synchronized
    private fun rebuildContactsIfNeeded() {
        if (contactRepairStarted) return
        if (!permissionManager.hasContacts()) return
        if (prefs.contactSyncVersion.get() >= CONTACT_SYNC_VERSION) return

        contactRepairStarted = true
        syncContacts.execute(
            Unit,
            onComplete = {
                prefs.contactSyncVersion.set(CONTACT_SYNC_VERSION)
                contactRepairStarted = false
                // Conversation rows point at the old contact objects. Rebinding is driven by the
                // conversation query's notification, so replace the visible result sets to make
                // every adapter read the rebuilt contacts immediately.
                refreshConversationData()
                Timber.i("Contact cache rebuilt for identity repair")
            },
            onError = { error ->
                contactRepairStarted = false
                Timber.w(error, "Contact identity repair failed")
            }
        )
    }

    /** Rebuilds every conversation-backed list after the contact cache changes underneath it. */
    private fun refreshConversationData() {
        newState {
            val refreshedPage = when (val currentPage = page) {
                is Inbox -> currentPage.copy(
                    data = conversationRepo.getConversations(prefs.unreadAtTop.get())
                )
                is Archived -> currentPage.copy(
                    data = conversationRepo.getConversations(prefs.unreadAtTop.get(), true)
                )
                else -> currentPage
            }

            copy(
                page = refreshedPage,
                tabData = buildTabData(conversationRepo, prefs.unreadAtTop.get()),
                starredMessages = messageRepo.getStarredMessages(),
                tabUnreadCounts = emptyMap()
            )
        }
        refreshTabUnreadCounts()
    }

    override fun bindView(view: MainView) {
        super.bindView(view)

        when {
            !permissionManager.isDefaultSms() -> view.requestDefaultSms()
            !permissionManager.hasReadSms() || !permissionManager.hasContacts() -> view.requestPermissions()
        }


        // when unreadAtTop preference changes, reload the model view data to refresh view
        prefs.unreadAtTop.asObservable()
            .skip(1)
            .debounce(400, TimeUnit.MILLISECONDS)
            .observeOn(AndroidSchedulers.mainThread())
            .withLatestFrom(state) { _, state ->
                if (state.page is Inbox) {
                    newState {
                        copy(
                            page = Inbox(data = conversationRepo.getConversations(prefs.unreadAtTop.get())),
                            tabData = buildTabData(conversationRepo, prefs.unreadAtTop.get()),
                            starredMessages = messageRepo.getStarredMessages(),
                            tabUnreadCounts = emptyMap()
                        )
                    }
                    refreshTabUnreadCounts()
                } else if (state.page is Archived) {
                    newState {
                        copy(page = Inbox(data = conversationRepo.getConversations(prefs.unreadAtTop.get(), true)))
                    }
                }
            }
            .autoDisposable(view.scope())
            .subscribe()

        // If the default SMS state changes, reflect it in the State
        view.activityResumedIntent
            .filter { resumed -> resumed }
            .observeOn(Schedulers.io())
            .map { permissionManager.isDefaultSms() }
            .distinctUntilChanged()
            .doOnNext { defaultSms -> newState { copy(defaultSms = defaultSms) } }
            .autoDisposable(view.scope())
            .subscribe()

        // If the SMS Permission state changes, reflect it in the State
        view.activityResumedIntent
            .filter { resumed -> resumed }
            .observeOn(Schedulers.io())
            .map { permissionManager.hasReadSms() }
            .distinctUntilChanged()
            .doOnNext { smsPermission -> newState { copy(smsPermission = smsPermission) } }
            .autoDisposable(view.scope())
            .subscribe()

        // If the Contacts Permission state changes, reflect it in the State
        view.activityResumedIntent
            .filter { resumed -> resumed }
            .observeOn(Schedulers.io())
            .map { permissionManager.hasContacts() }
            .distinctUntilChanged()
            .doOnNext { contactPermission -> newState { copy(contactPermission = contactPermission) } }
            .autoDisposable(view.scope())
            .subscribe()

        // If the Notifications Permission state changes, reflect it in the State
        view.activityResumedIntent
            .filter { resumed -> resumed }
            .observeOn(Schedulers.io())
            .map { permissionManager.hasNotifications() }
            .distinctUntilChanged()
            .doOnNext { notificationPermission -> newState { copy(notificationPermission = notificationPermission) } }
            .autoDisposable(view.scope())
            .subscribe()

        // If we go from not having all SMS permissions to having them, sync messages
        view.activityResumedIntent
            .filter { resumed -> resumed }
            .observeOn(Schedulers.io())
            .map { permissionManager.isDefaultSms() && permissionManager.hasReadSms() && permissionManager.hasContacts() }
            .distinctUntilChanged()
            .skip(1)
            .filter { hasAllPermissions -> hasAllPermissions }
            .autoDisposable(view.scope())
            .subscribe {
                syncMessages.execute(Unit)
                rebuildContactsIfNeeded()
            }

        // Launch screen from intent
        view.onNewIntentIntent
                .autoDisposable(view.scope())
                .subscribe { intent ->
                    when (intent.getStringExtra("screen")) {
                        "compose" -> navigator.showConversation(intent.getLongExtra("threadId", 0))
                        "blocking" -> navigator.showBlockedConversations()
                    }
                }

        // Show changelog
        if (changelogManager.didUpdate()) {
            if (Locale.getDefault().language.startsWith("en")) {
                GlobalScope.launch(Dispatchers.Main) {
                    val changelog = changelogManager.getChangelog()
                    changelogManager.markChangelogSeen()
                    view.showChangelog(changelog)
                }
            } else {
                changelogManager.markChangelogSeen()
            }
        } else {
            changelogManager.markChangelogSeen()
        }

        view.changelogMoreIntent
                .autoDisposable(view.scope())
                .subscribe { externalNavigator.showChangelog() }

        view.queryChangedIntent
            .debounce(200, TimeUnit.MILLISECONDS)
            .observeOn(AndroidSchedulers.mainThread())
            .map { query -> query.trim() }
            .distinctUntilChanged()
            .doOnNext { query ->
                if (query.length < 2) {
                    newState {
                        if (page is Searching) {
                            copy(page = Inbox(data = conversationRepo.getConversations(prefs.unreadAtTop.get())))
                        } else {
                            this
                        }
                    }
                } else {
                    newState {
                        val searchPage = (page as? Searching) ?: Searching()
                        copy(page = searchPage.copy(loading = true, data = null))
                    }
                }
            }
            // switchMap prevents a slow older query from overwriting results for newer text.
            .switchMap { query ->
                if (query.length < 2) {
                    Observable.empty<List<SearchResult>>()
                } else {
                    Observable.fromCallable { conversationRepo.searchConversations(query) }
                        .subscribeOn(Schedulers.io())
                        .onErrorReturn { error ->
                            Timber.e(error, "Conversation search failed")
                            emptyList()
                        }
                }
            }
            .observeOn(AndroidSchedulers.mainThread())
            .autoDisposable(view.scope())
            .subscribe { data ->
                newState {
                    val searchPage = page as? Searching
                    if (searchPage != null) {
                        copy(page = searchPage.copy(loading = false, data = data))
                    } else {
                        this
                    }
                }
            }

        view.activityResumedIntent
                .filter { resumed -> !resumed }
                .switchMap {
                    // Take until the activity is resumed
                    prefs.keyChanges
                            .filter { key -> key.contains("theme") }
                            .map { true }
                            .mergeWith(prefs.autoColor.asObservable().skip(1))
                            .doOnNext { view.themeChanged() }
                            .takeUntil(view.activityResumedIntent.filter { resumed -> resumed })
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.composeIntent
                .autoDisposable(view.scope())
                .subscribe { navigator.showCompose() }

        view.homeIntent
                .withLatestFrom(state) { _, state ->
                    when {
                        state.page is Searching -> view.clearSearch()
                        state.page is Inbox && state.page.selected > 0 -> view.clearSelection()
                        state.page is Archived && state.page.selected > 0 -> view.clearSelection()

                        else -> newState { copy(drawerOpen = true) }
                    }
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.drawerToggledIntent
            .doOnNext {
                newState { copy(drawerOpen = it) }
                view.drawerToggled(it)
            }
            .autoDisposable(view.scope())
            .subscribe { open -> newState { copy(drawerOpen = open) } }

        view.navigationIntent
                .withLatestFrom(state) { drawerItem, state ->
                    newState { copy(drawerOpen = false) }
                    when (drawerItem) {
                        NavItem.BACK -> when {
                            state.drawerOpen -> Unit
                            state.page is Searching -> view.clearSearch()
                            state.page is Inbox && state.page.selected > 0 -> view.clearSelection()
                            state.page is Archived && state.page.selected > 0 -> view.clearSelection()
                            state.page !is Inbox -> {
                                newState { copy(page = Inbox(data = conversationRepo.getConversations(prefs.unreadAtTop.get()))) }
                            }
                            else -> newState { copy(hasError = true) }
                        }
                        NavItem.TRASH -> navigator.showTrash()
                        NavItem.BACKUP -> navigator.showBackup()
                        NavItem.SCHEDULED -> navigator.showScheduled(null)
                        NavItem.BLOCKING -> navigator.showBlockedConversations()
                        NavItem.MESSAGE_UTILS -> navigator.showMessageUtils()
                        NavItem.SETTINGS -> navigator.showSettings()
                        NavItem.ABOUT -> navigator.showAbout()
//                        NavItem.PLUS -> navigator.showQksmsPlusActivity("main_menu")
//                        NavItem.HELP -> navigator.showSupport()
                        NavItem.INVITE -> externalNavigator.showInvite()
                        else -> Unit
                    }
                    drawerItem
                }
                .distinctUntilChanged()
                .doOnNext { drawerItem ->
                    when (drawerItem) {
                        NavItem.INBOX -> newState { copy(page = Inbox(data = conversationRepo.getConversations(prefs.unreadAtTop.get()))) }
                        NavItem.ARCHIVED -> newState { copy(page = Archived(data = conversationRepo.getConversations(prefs.unreadAtTop.get(), true))) }
                        else -> Unit
                    }
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
            .filter { itemId -> itemId == R.id.select_all }
            .autoDisposable(view.scope())
            .subscribe { view.toggleSelectAll() }

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.archive }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    markArchived.execute(conversations)
                    lastArchivedThreadIds = conversations.toList()
                    view.showArchivedSnackbar(lastArchivedThreadIds.count(), true)
                    view.clearSelection()
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.unarchive }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    markUnarchived.execute(conversations.toList())
                    view.showArchivedSnackbar(conversations.count(), false)
                    view.clearSelection()
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.delete }
                .filter { permissionManager.isDefaultSms().also { if (!it) view.requestDefaultSms() } }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    view.showDeleteDialog(conversations)
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.add }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations -> conversations }
                .doOnNext { view.clearSelection() }
                .filter { conversations -> conversations.size == 1 }
                .map { conversations -> conversations.first() }
                .mapNotNull(conversationRepo::getConversation)
                .map { conversation -> conversation.recipients }
                .mapNotNull { recipients -> recipients[0]?.address?.takeIf { recipients.size == 1 } }
                .doOnNext(externalNavigator::addContact)
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.pin }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    markPinned.execute(conversations.toList())
                    view.clearSelection()
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.unpin }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    markUnpinned.execute(conversations.toList())
                    view.clearSelection()
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.read }
                .filter { permissionManager.isDefaultSms().also { if (!it) view.requestDefaultSms() } }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    markRead.execute(conversations.toList())
                    view.clearSelection()
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.unread }
                .filter { permissionManager.isDefaultSms().also { if (!it) view.requestDefaultSms() } }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    markUnread.execute(conversations.toList())
                    view.clearSelection()
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.block }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    view.showBlockingDialog(conversations.toList(), true)
                    view.clearSelection()
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
                .filter { itemId -> itemId == R.id.move_to }
                .withLatestFrom(view.conversationsSelectedIntent) { _, conversations ->
                    view.showMoveToDialog(conversations.toList())
                }
                .autoDisposable(view.scope())
                .subscribe()

        view.optionsItemIntent
            .filter { itemId -> itemId == R.id.rename }
            .withLatestFrom(view.conversationsSelectedIntent) { _, conversationIds -> conversationIds.first() }
            .mapNotNull { conversationId -> conversationRepo.getConversation(conversationId) }
            .autoDisposable(view.scope())
            .subscribe { conversation -> view.showRenameDialog(conversation.name) }

//        view.plusBannerIntent
//                .autoDisposable(view.scope())
//                .subscribe {
//                    newState { copy(drawerOpen = false) }
//                    navigator.showQksmsPlusActivity("main_banner")
//                }

        view.rateIntent
                .autoDisposable(view.scope())
                .subscribe {
                    externalNavigator.showRating()
                    ratingManager.rate()
                }

        view.dismissRatingIntent
                .autoDisposable(view.scope())
                .subscribe { ratingManager.dismiss() }

        view.conversationsSelectedIntent
                .withLatestFrom(state) { selection, state ->
                    val conversations = selection.mapNotNull(conversationRepo::getConversation)
                    val add = conversations.firstOrNull()
                            ?.takeIf { conversations.size == 1 }
                            ?.takeIf { conversation -> conversation.recipients.size == 1 }
                            ?.recipients?.first()
                            ?.takeIf { recipient -> recipient.contact == null } != null
                    val pin = conversations.sumBy { if (it.pinned) -1 else 1 } >= 0
                    val read = when (conversations.size) {
                        0    -> false
                        1    -> conversations[0].unread
                        else -> true
                    }
                    val selected = selection.size

                    when (state.page) {
                        is Inbox -> {
                            val page = state.page.copy(addContact = add, markPinned = pin, markRead = read, selected = selected)
                            newState { copy(page = page) }
                        }

                        is Archived -> {
                            val page = state.page.copy(addContact = add, markPinned = pin, markRead = read, selected = selected)
                            newState { copy(page = page) }
                        }

                        is Searching -> {} // Ignore
                        else -> {}
                    }
                }
                .autoDisposable(view.scope())
                .subscribe()

        // Delete the conversation. Hide the rows immediately: the Realm transaction can wait
        // behind an in-flight full sync, and a row that stays visible for that whole window
        // looks like the tap was ignored. The helpers clear the optimistic hide once the
        // transaction completes, or restore the rows if it fails.
        view.confirmDeleteIntent
                .autoDisposable(view.scope())
                .subscribe { conversations ->
                    val threadIds = conversations.distinct()
                    if (threadIds.isNotEmpty()) {
                        // Journal the conversation's messages before hiding it, exactly like a
                        // single-message delete. The Realm write can wait behind a full sync;
                        // without this commit a process death in that window brings the whole
                        // conversation back.
                        val journal = messageRepo.journalPendingTrashThreads(threadIds)

                        view.hidePendingDeleteConversations(threadIds)
                        view.clearSelection()
                        deleteConversations.execute(
                            threadIds,
                            onComplete = { view.confirmPendingDeleteConversations(threadIds) },
                            onError = { error ->
                                prefs.clearPendingTrash(journal.messageIds)
                                prefs.clearPendingTrashIdentities(journal.identities)
                                view.restorePendingDeleteConversations(threadIds)
                                Timber.e(error, "Unable to delete conversations")
                            }
                        )
                    }
                }

        // Archive the conversation (after confirmation, when "Confirm before archiving" is on)
        view.confirmArchiveIntent
                .autoDisposable(view.scope())
                .subscribe { conversations ->
                    markArchived.execute(conversations.toList()) {
                        lastArchivedThreadIds = conversations.toList()
                        view.showArchivedSnackbar(conversations.size, true)
                    }
                }

        view.renameConversationIntent
            .withLatestFrom(view.conversationsSelectedIntent) { newConversationName, selectedConversationIds ->
                Pair(newConversationName, selectedConversationIds.first())
            }
            .doOnNext { view.clearSelection() }
            .map { newNameAndConversationId ->
                conversationRepo.setConversationName(
                    newNameAndConversationId.second,
                    newNameAndConversationId.first
                )
                    .subscribeOn(Schedulers.io())
                    .observeOn(AndroidSchedulers.mainThread())
            }
            .flatMapCompletable { it }
            .autoDisposable(view.scope())
            .subscribe()

        // Move the selected conversations to a category, and remember the choice as a sender rule
        // for each of their recipients so future messages from them sort the same way
        view.moveToIntent
            .withLatestFrom(view.conversationsSelectedIntent) { category, conversationIds ->
                category to conversationIds.toList()
            }
            .doOnNext { view.clearSelection() }
            .observeOn(Schedulers.io())
            .autoDisposable(view.scope())
            .subscribe { (category, conversationIds) ->
                conversationRepo.updateCategoryOverride(conversationIds, category)
                conversationIds.forEach { conversationId ->
                    conversationRepo.getConversation(conversationId)?.recipients?.forEach { recipient ->
                        senderCategoryRuleRepo.setRule(recipient.address, category)
                    }
                }
            }

        view.swipeConversationIntent
                .autoDisposable(view.scope())
                .subscribe { (threadId, direction) ->
                    val action =
                        if (direction == ItemTouchHelper.RIGHT) prefs.swipeRight.get()
                        else prefs.swipeLeft.get()
                    when (action) {
                        Preferences.SWIPE_ACTION_ARCHIVE ->
                            if (prefs.confirmArchive.get()) {
                                view.showArchiveDialog(listOf(threadId))
                            } else {
                                markArchived.execute(listOf(threadId)) {
                                    lastArchivedThreadIds = listOf(threadId)
                                    view.showArchivedSnackbar(1, true)
                                }
                            }
                        Preferences.SWIPE_ACTION_DELETE ->
                            view.showDeleteDialog(listOf(threadId))
                        Preferences.SWIPE_ACTION_BLOCK ->
                            view.showBlockingDialog(listOf(threadId), true)
                        Preferences.SWIPE_ACTION_CALL -> {
                            (
                                messageRepo.getMessagesSync(threadId).lastOrNull { !it.isMe() }
                                    ?.address // most recent non-me msg address
                                ?: conversationRepo.getConversation(threadId)
                                    ?.recipients?.firstOrNull()?.address  // first recipient in convo
                            )?.let(externalNavigator::makePhoneCall)
                        }
                        Preferences.SWIPE_ACTION_READ -> markRead.execute(listOf(threadId))
                        Preferences.SWIPE_ACTION_UNREAD -> markUnread.execute(listOf(threadId))
                        Preferences.SWIPE_ACTION_SPEAK -> speakThreads.execute(listOf(threadId))
                    }
                }

        view.undoArchiveIntent
                .autoDisposable(view.scope())
                .subscribe {
                    markUnarchived.execute(lastArchivedThreadIds.toList())
                    lastArchivedThreadIds = listOf()
                }

        view.snackbarButtonIntent
                .withLatestFrom(state) { _, state ->
                    when {
                        !state.defaultSms -> view.requestDefaultSms()
                        !state.smsPermission -> view.requestPermissions()
                        !state.contactPermission -> view.requestPermissions()
                        !state.notificationPermission -> {
                            if (prefs.hasAskedForNotificationPermission.get()) {
                                externalNavigator.showPermissionsInSettings()
                            } else {
                                prefs.hasAskedForNotificationPermission.set(true)
                                view.requestPermissions()
                            }
                        }
                    }
                }
                .autoDisposable(view.scope())
                .subscribe()

        // Recompute the tab unread-count badges whenever any tab's conversation list changes (a
        // message read/unread, a new message arriving, or a conversation being moved to another
        // tab via "Move to..."), instead of only on resume, so a moved conversation's unread
        // badge follows it immediately. tabData's RealmResults are already live (findAllAsync),
        // this just derives the counts from that same live data instead of a one-off snapshot.
        disposables += state
            .map { it.tabData to it.starredMessages }
            .distinctUntilChanged()
            .switchMap { (tabData, starred) ->
                // Starred lives outside tabData, so it needs merging in separately or its badge
                // never updates. Mapped to Unit so the two result types can share one stream.
                val sources = tabData.values.filterNotNull().map { it.asObservable().map { _ -> Unit } } +
                        listOfNotNull(starred?.asObservable()?.map { _ -> Unit })
                Observable.merge(sources)
            }
            .observeOn(Schedulers.io())
            .subscribe {
                newState { copy(tabUnreadCounts = buildTabUnreadCounts(conversationRepo, messageRepo)) }
            }

        // Refresh tab contents/unread counts on resume too, as a fallback in case data changed
        // while the process was backgrounded and missed the live listeners above
        view.activityResumedIntent
            .filter { resumed -> resumed }
            // These are live RealmResults consumed by UI adapters, so create them on
            // the main thread. Only the scalar unread counts are moved to IO below.
            .observeOn(AndroidSchedulers.mainThread())
            .autoDisposable(view.scope())
            .subscribe {
                newState {
                    copy(
                        tabData = buildTabData(conversationRepo, prefs.unreadAtTop.get()),
                        starredMessages = messageRepo.getStarredMessages()
                    )
                }
                refreshTabUnreadCounts()
            }
    }

    /**
     * Badge counts are Realm count queries across several categories. Run them away from the
     * main thread both on startup and when the unread-sort preference changes.
     */
    private fun refreshTabUnreadCounts() {
        disposables += Observable.fromCallable {
            buildTabUnreadCounts(conversationRepo, messageRepo)
        }
            .subscribeOn(Schedulers.io())
            .subscribe(
                { unreadCounts -> newState { copy(tabUnreadCounts = unreadCounts) } },
                { error -> Timber.e(error, "Unable to load unread-count badges") }
            )
    }

}

// Message sorting: conversations are bucketed into tabs by category, rather than through the
// MainPage sealed class, since tabs coexist with whichever page is showing. Starred is excluded
// here - it lists messages, not conversations, and is carried separately in MainState.
private fun buildTabData(conversationRepo: ConversationRepository, unreadAtTop: Boolean): Map<Tab, RealmResults<Conversation>?> =
    Tab.values()
        .filter { tab -> tab.category != null }
        .associateWith { tab ->
            conversationRepo.getConversationsByCategory(unreadAtTop, requireNotNull(tab.category))
        }

private fun buildTabUnreadCounts(
    conversationRepo: ConversationRepository,
    messageRepo: MessageRepository
): Map<Tab, Long> =
    Tab.values().associateWith { tab ->
        if (tab == Tab.STARRED) messageRepo.getUnreadStarredCount()
        else conversationRepo.getUnreadCountByCategory(requireNotNull(tab.category))
    }