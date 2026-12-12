package dev.octoshrimpy.quik.util

import android.content.Context
import android.net.Uri
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

/**
 * Minimal, explicitly-enabled diagnostics writer.
 *
 * Debug builds enable this from QKApplication. It writes short, non-content lines (ids, counts,
 * provider identities) to a per-process file in Downloads so a delete/sync failure can be
 * diagnosed without root or adb. It is intentionally not routed through Timber: full debug
 * logging is noisy and has to be enabled manually.
 */
object DiagLog {
    @Volatile
    var enabled: Boolean = false

    private val lock = Any()
    private var uri: Uri? = null
    private var failed: Boolean = false

    fun log(context: Context, tag: String, message: String) {
        if (!enabled) return

        synchronized(lock) {
            if (failed) return
            try {
                val fileUri = uri ?: createFile(context)?.also { uri = it } ?: run {
                    failed = true
                    return
                }
                val line = "${timestamp()} $tag: $message\n"
                FileUtils.append(context, fileUri, line.toByteArray())
            } catch (error: Exception) {
                // Diagnostics must never break the app or recurse into logging.
                failed = true
            }
        }
    }

    private fun createFile(context: Context): Uri? {
        val name = "FoxholeMessages-diag-${SimpleDateFormat("yyyyMMdd-HHmmss", Locale.US).format(Date())}.log"
        val (file, error) = FileUtils.create(
            FileUtils.Location.Downloads,
            context,
            name,
            "text/plain"
        )
        return if (error == null && file != Uri.EMPTY) file else null
    }

    private fun timestamp(): String =
        SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US).format(Date())
}
