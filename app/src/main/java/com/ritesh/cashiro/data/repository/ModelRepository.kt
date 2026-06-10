package com.ritesh.cashiro.data.repository

import android.app.DownloadManager
import android.content.Context
import android.os.Environment
import android.util.Log
import com.ritesh.cashiro.core.Constants
import com.ritesh.cashiro.data.preferences.UserPreferencesRepository
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.File
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class ModelRepository @Inject constructor(
    @ApplicationContext private val context: Context,
    private val userPreferencesRepository: UserPreferencesRepository
) {
    private val downloadManager = context.getSystemService(Context.DOWNLOAD_SERVICE) as DownloadManager
    private val repositoryScope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private var monitorJob: kotlinx.coroutines.Job? = null
    private val _modelState = MutableStateFlow(ModelState.LOADING)
    val modelState: Flow<ModelState> = _modelState.asStateFlow()

    init {
        checkModelState()
    }

    private val _downloadProgress = MutableStateFlow(0)
    val downloadProgress: Flow<Int> = _downloadProgress.asStateFlow()

    /** Final resting place for the model — internal storage, always accessible to native code. */
    fun getModelFile(): File {
        val dir = File(context.filesDir, "models")
        if (!dir.exists()) dir.mkdirs()
        return File(dir, Constants.ModelDownload.MODEL_FILE_NAME)
    }

    /** Temporary download location used by DownloadManager (external files dir). */
    fun getExternalDownloadFile(): File =
        File(
            context.getExternalFilesDir(Environment.DIRECTORY_DOWNLOADS),
            Constants.ModelDownload.MODEL_FILE_NAME
        )

    fun isModelDownloaded(): Boolean {
        val modelFile = getModelFile()
        val exists = modelFile.exists()
        val size = if (exists) modelFile.length() else 0L
        val minSize = (Constants.ModelDownload.MODEL_SIZE_BYTES * 0.90).toLong()
        val isDownloaded = exists && size >= minSize
        Log.d("ModelRepository", "Checking model: path=${modelFile.absolutePath} exists=$exists size=${size / 1024 / 1024}MB isDownloaded=$isDownloaded")
        return isDownloaded
    }

    fun updateModelState(state: ModelState) {
        Log.d("ModelRepository", "Updating model state from ${_modelState.value} to $state")
        _modelState.value = state
    }

    fun updateDownloadProgress(progress: Int) {
        _downloadProgress.value = progress
    }

    fun checkModelState() {
        repositoryScope.launch {
            val activeDownloadId = userPreferencesRepository.getActiveDownloadId()
            if (activeDownloadId != null) {
                Log.d("ModelRepository", "checkModelState: active download found, monitoring ID: $activeDownloadId")
                monitorDownload(activeDownloadId)
                return@launch
            }

            // Migrate model from old external path to internal storage if needed
            migrateModelToInternalStorage()

            val newState = if (isModelDownloaded()) ModelState.READY else ModelState.NOT_DOWNLOADED
            Log.d("ModelRepository", "checkModelState: setting state to $newState")
            _modelState.value = newState
        }
    }

    /**
     * Moves the model file from the old external download location to internal storage.
     * This handles devices where the native MediaPipe engine cannot open files from
     * external app-private storage (observed on Android 16+).
     */
    private suspend fun migrateModelToInternalStorage() = withContext(Dispatchers.IO) {
        val externalFile = getExternalDownloadFile()
        val internalFile = getModelFile()
        if (externalFile.exists() && !internalFile.exists()) {
            Log.d("ModelRepository", "Migrating model from external to internal storage")
            val success = externalFile.copyTo(internalFile, overwrite = true).exists()
            if (success) {
                externalFile.delete()
                Log.d("ModelRepository", "Migration complete")
            } else {
                Log.w("ModelRepository", "Migration failed — will retry next launch")
            }
        }
    }

    fun monitorDownload(downloadId: Long) {
        monitorJob?.cancel()
        monitorJob = repositoryScope.launch {
            Log.d("ModelRepository", "Starting monitoring for download ID: $downloadId")
            _modelState.value = ModelState.DOWNLOADING

            while (isActive && _modelState.value == ModelState.DOWNLOADING) {
                val query = DownloadManager.Query().setFilterById(downloadId)
                val cursor = downloadManager.query(query)

                if (cursor != null && cursor.moveToFirst()) {
                    val bytesColumnIndex = cursor.getColumnIndex(DownloadManager.COLUMN_BYTES_DOWNLOADED_SO_FAR)
                    val totalBytesColumnIndex = cursor.getColumnIndex(DownloadManager.COLUMN_TOTAL_SIZE_BYTES)
                    val statusColumnIndex = cursor.getColumnIndex(DownloadManager.COLUMN_STATUS)

                    if (bytesColumnIndex != -1 && totalBytesColumnIndex != -1) {
                        val bytesDownloaded = cursor.getLong(bytesColumnIndex)
                        val bytesTotal = cursor.getLong(totalBytesColumnIndex)
                        if (bytesTotal > 0) {
                            _downloadProgress.value = (bytesDownloaded * 100 / bytesTotal).toInt()
                        }
                    }

                    if (statusColumnIndex != -1) {
                        when (cursor.getInt(statusColumnIndex)) {
                            DownloadManager.STATUS_SUCCESSFUL -> {
                                Log.d("ModelRepository", "Download successful, moving model to internal storage")
                                cursor.close()
                                _downloadProgress.value = 100
                                moveDownloadedModelToInternalStorage()
                                _modelState.value = if (isModelDownloaded()) ModelState.READY else ModelState.ERROR
                                userPreferencesRepository.clearActiveDownloadId()
                                return@launch
                            }
                            DownloadManager.STATUS_FAILED -> {
                                Log.d("ModelRepository", "Download failed")
                                _modelState.value = ModelState.NOT_DOWNLOADED
                                _downloadProgress.value = 0
                                userPreferencesRepository.clearActiveDownloadId()
                                cursor.close()
                                return@launch
                            }
                        }
                    }
                }
                cursor?.close()
                delay(1000)
            }
        }
    }

    private suspend fun moveDownloadedModelToInternalStorage() = withContext(Dispatchers.IO) {
        val externalFile = getExternalDownloadFile()
        val internalFile = getModelFile()
        if (!externalFile.exists()) {
            Log.w("ModelRepository", "External download file not found after completion")
            return@withContext
        }
        try {
            externalFile.copyTo(internalFile, overwrite = true)
            externalFile.delete()
            Log.d("ModelRepository", "Model moved to internal storage: ${internalFile.absolutePath} (${internalFile.length() / 1024 / 1024}MB)")
        } catch (e: Exception) {
            Log.e("ModelRepository", "Failed to move model to internal storage", e)
        }
    }

    fun deleteModel(): Boolean {
        val internalFile = getModelFile()
        val externalFile = getExternalDownloadFile()
        externalFile.delete()
        return if (internalFile.exists()) {
            val deleted = internalFile.delete()
            if (deleted) _modelState.value = ModelState.NOT_DOWNLOADED
            deleted
        } else {
            _modelState.value = ModelState.NOT_DOWNLOADED
            true
        }
    }
}

enum class ModelState {
    NOT_DOWNLOADED,
    DOWNLOADING,
    READY,
    LOADING,
    ERROR
}
