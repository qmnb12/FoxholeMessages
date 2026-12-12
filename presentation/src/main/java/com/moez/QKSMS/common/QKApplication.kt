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
package dev.octoshrimpy.quik.common

import android.app.Activity
import android.app.Application
import android.app.Service
import android.content.BroadcastReceiver
import androidx.emoji2.bundled.BundledEmojiCompatConfig
import androidx.emoji2.text.EmojiCompat
import androidx.work.Configuration
import androidx.work.WorkManager
import androidx.work.WorkerFactory
import com.uber.rxdogtag.RxDogTag
import com.uber.rxdogtag.autodispose.AutoDisposeConfigurer
import dagger.android.AndroidInjector
import dagger.android.DispatchingAndroidInjector
import dagger.android.HasActivityInjector
import dagger.android.HasBroadcastReceiverInjector
import dagger.android.HasServiceInjector
import dev.octoshrimpy.quik.BuildConfig
import dev.octoshrimpy.quik.R
import dev.octoshrimpy.quik.common.util.FileLoggingTree
import dev.octoshrimpy.quik.injection.AppComponentManager
import dev.octoshrimpy.quik.injection.appComponent
import dev.octoshrimpy.quik.interactor.SpeakThreads
import dev.octoshrimpy.quik.manager.BillingManager
import dev.octoshrimpy.quik.manager.ReferralManager
import dev.octoshrimpy.quik.migration.QkMigration
import dev.octoshrimpy.quik.migration.QkRealmMigration
import dev.octoshrimpy.quik.model.Message
import dev.octoshrimpy.quik.repository.ConversationRepository
import dev.octoshrimpy.quik.repository.MessageRepository
import dev.octoshrimpy.quik.service.PurgeTrashService
import dev.octoshrimpy.quik.util.DiagLog
import dev.octoshrimpy.quik.util.NightModeManager
import dev.octoshrimpy.quik.util.Preferences
import dev.octoshrimpy.quik.worker.HousekeepingWorker
import io.realm.Realm
import io.realm.RealmConfiguration
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.launch
import timber.log.Timber
import javax.inject.Inject

class QKApplication : Application(), HasActivityInjector, HasBroadcastReceiverInjector, HasServiceInjector {

    /**
     * Inject these so that they are forced to initialize
     */
    @Suppress("unused")
    @Inject lateinit var qkMigration: QkMigration

    @Inject lateinit var billingManager: BillingManager
    @Inject lateinit var conversationRepo: ConversationRepository
    @Inject lateinit var dispatchingActivityInjector: DispatchingAndroidInjector<Activity>
    @Inject lateinit var dispatchingBroadcastReceiverInjector: DispatchingAndroidInjector<BroadcastReceiver>
    @Inject lateinit var dispatchingServiceInjector: DispatchingAndroidInjector<Service>
    @Inject lateinit var fileLoggingTree: FileLoggingTree
    @Inject lateinit var messageRepo: MessageRepository
    @Inject lateinit var nightModeManager: NightModeManager
    @Inject lateinit var prefs: Preferences
    @Inject lateinit var realmMigration: QkRealmMigration
    @Inject lateinit var referralManager: ReferralManager
    @Inject lateinit var workerFactory: WorkerFactory

    override fun onCreate() {
        super.onCreate()

        // set translated "no messages" string for speakThreads interactor
        SpeakThreads.setNoMessagesString(getString(R.string.speak_no_messages))

        AppComponentManager.init(this)
        appComponent.inject(this)

        Realm.init(this)
        Realm.setDefaultConfiguration(RealmConfiguration.Builder()
                .compactOnLaunch()
                .migration(realmMigration)
                .schemaVersion(QkRealmMigration.SCHEMA_VERSION)
                .build())

        qkMigration.performMigration()

        // Trash retention isn't user-configurable (unlike OTP retention), so this job is
        // always scheduled rather than toggled from a settings screen
        PurgeTrashService.scheduleJob(this)

        GlobalScope.launch(Dispatchers.IO) {
            referralManager.trackReferrer()
            billingManager.checkForPurchases()
            billingManager.queryProducts()
        }

        nightModeManager.updateCurrentTheme()

        // configure timber logging
        Timber.plant(Timber.DebugTree(), fileLoggingTree)

        // Diagnostics are debug-only and write short, non-content lines to Downloads.
        DiagLog.enabled = BuildConfig.DEBUG

        // A delete journaled from the UI may never have reached Realm if the process was killed
        // first. Replay it before the first screen is shown, and recompute the conversations
        // those messages belonged to so their previews stop pointing at a trashed message.
        GlobalScope.launch(Dispatchers.IO) {
            try {
                val affectedThreads = messageRepo.replayPendingTrash()
                if (affectedThreads.isNotEmpty()) {
                    conversationRepo.updateConversations(affectedThreads)
                }
                logStartupDiagnostics()
            } catch (error: Exception) {
                Timber.e(error, "Unable to replay pending trash at startup")
                DiagLog.log(
                    this@QKApplication,
                    "startup-error",
                    error.javaClass.simpleName + ": " + (error.message ?: "")
                )
            }
        }

        // FileLoggingTree only ever sees what's explicitly logged via Timber - an actual fatal
        // crash goes straight to the system's default handler and kills the process without
        // ever being logged, so exported logs never show why the app closed. Hook in a global
        // handler that logs the crash first (FileLoggingTree writes asynchronously via
        // Schedulers.io(), so give it a moment to flush before actually dying) and then defers
        // to the previous default handler so normal crash/ANR reporting still happens.
        val defaultExceptionHandler = Thread.getDefaultUncaughtExceptionHandler()
        Thread.setDefaultUncaughtExceptionHandler { thread, throwable ->
            try {
                Timber.e(throwable, "FATAL EXCEPTION on thread ${thread.name}")
                Thread.sleep(500)
            } catch (e: Throwable) {
                // never let the crash handler itself throw
            } finally {
                defaultExceptionHandler?.uncaughtException(thread, throwable)
            }
        }

        // configure emoji compatibility with bundled package
        // (bundled library works with no play-services/gsm os versions)
        EmojiCompat.init(BundledEmojiCompatConfig(this)
            .registerInitCallback(object: EmojiCompat.InitCallback() {
                override fun onInitialized() {
                    super.onInitialized()
                    Timber.v("bundled emojicompat initialized")
                }

                override fun onFailed(throwable: Throwable?) {
                    super.onFailed(throwable)
                    Timber.e("bundled emojicompat initialization failed")
                }
            })
        )

        // rxdogtag provides 'look-back' for exceptions in rxjava2 'chains'
        RxDogTag.builder()
                .configureWith(AutoDisposeConfigurer::configure)
                .install()

        // init work manager with custom factory supporting dagger/injection capability
        WorkManager.initialize(
            this,
            Configuration.Builder().setWorkerFactory(workerFactory).build()
        )

        // register, or re-register, housekeeping work manager
        HousekeepingWorker.register(applicationContext)
    }

    /**
     * Debug-only snapshot of the pieces that decide whether a delete is really durable:
     * the nullable deletedAt column, its current rows, the durable journal, and duplicate
     * provider identities (which used to leave a second copy of the "deleted" message behind).
     */
    private fun logStartupDiagnostics() {
        Realm.getDefaultInstance().use { realm ->
            try {
                val schema = realm.schema.get("Message")
                val fieldType = schema?.getFieldType("deletedAt")?.toString() ?: "missing"
                val nullable = schema?.isNullable("deletedAt")?.toString() ?: "unknown"
                val total = realm.where(Message::class.java).count()
                val trashed = realm.where(Message::class.java).isNotNull("deletedAt").count()
                val pendingIds = prefs.getPendingTrashMessageIds()
                val pendingIdentities = prefs.getPendingTrashIdentities()
                val duplicates = realm.where(Message::class.java)
                    .notEqualTo("contentId", 0L)
                    .findAll()
                    .groupBy { message -> message.type to message.contentId }
                    .filterValues { messages -> messages.size > 1 }

                DiagLog.log(
                    this,
                    "startup",
                    "version=${BuildConfig.VERSION_NAME}(${BuildConfig.VERSION_CODE}) " +
                            "deletedAtType=$fieldType nullable=$nullable total=$total " +
                            "trashed=$trashed pendingIds=${pendingIds.size} " +
                            "pendingIdentities=${pendingIdentities.size} " +
                            "duplicateGroups=${duplicates.size}"
                )

                if (pendingIds.isNotEmpty() || pendingIdentities.isNotEmpty()) {
                    DiagLog.log(
                        this,
                        "startup-journal",
                        "ids=$pendingIds identities=$pendingIdentities"
                    )
                }

                duplicates.entries.take(5).forEach { (identity, messages) ->
                    DiagLog.log(
                        this,
                        "startup-duplicate",
                        "$identity count=${messages.size} " +
                                "ids=${messages.map { it.id }} " +
                                "deletedAt=${messages.map { it.deletedAt }}"
                    )
                }
            } catch (error: Exception) {
                DiagLog.log(
                    this,
                    "startup-diag-error",
                    error.javaClass.simpleName + ": " + (error.message ?: "")
                )
            }
        }
    }

    override fun activityInjector(): AndroidInjector<Activity> {
        return dispatchingActivityInjector
    }

    override fun broadcastReceiverInjector(): AndroidInjector<BroadcastReceiver> {
        return dispatchingBroadcastReceiverInjector
    }

    override fun serviceInjector(): AndroidInjector<Service> {
        return dispatchingServiceInjector
    }

}