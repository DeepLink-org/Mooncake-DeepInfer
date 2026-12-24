#include "storage/distributed/hf3fs_adapter.h"

#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"
#include "hf3fs/hf3fs.h"

namespace mooncake {

namespace {

// Bounded wait for one USRBIO CQE. MC_HF3FS_IO_TIMEOUT_SEC (seconds) bounds
// each hf3fs_wait_for_ios call so a hung or remounted 3fs mount surfaces as
// an error instead of blocking the caller forever. Zero (default) keeps the
// historical infinite wait.
int64_t IoTimeoutSec() {
    static const int64_t timeout =
        Environ::ReadOr(Hf3fsIoEnvironmentVariables::MC_HF3FS_IO_TIMEOUT_SEC,
                        int64_t{0});
    return timeout;
}

}  // namespace

// Destructor must be defined in .cpp where USRBIOResourceManager is complete.
Hf3fsAdapter::~Hf3fsAdapter() = default;

Hf3fsAdapter::Hf3fsAdapter() = default;

tl::expected<void, ErrorCode> Hf3fsAdapter::Init(
    const std::string& mount_path) {
    resource_manager_ = std::make_unique<USRBIOResourceManager>();
    Hf3fsConfig config{};
    char hf3fs_mount_point[PATH_MAX] = {};
    int ret = hf3fs_extract_mount_point(
        hf3fs_mount_point, sizeof(hf3fs_mount_point), mount_path.c_str());
    if (ret > 0 && ret <= static_cast<int>(sizeof(hf3fs_mount_point))) {
        config.mount_root = hf3fs_mount_point;
    } else {
        config.mount_root = mount_path;
    }
    config.io_timeout_sec = IoTimeoutSec();
    resource_manager_->setDefaultParams(config);
    return {};
}

tl::expected<void, ErrorCode> Hf3fsAdapter::Shutdown() {
    resource_manager_.reset();
    return {};
}

tl::expected<void, ErrorCode> Hf3fsAdapter::DeleteFile(
    const std::string& path) {
    if (::unlink(path.c_str()) != 0) {
        if (errno == ENOENT) {
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

// Note: FileExists and DeleteFile use POSIX access()/unlink() via the
// kernel VFS mount. This assumes 3FS's FUSE mount namespace is consistent
// with the USRBIO namespace used for read/write I/O.

tl::expected<bool, ErrorCode> Hf3fsAdapter::FileExists(
    const std::string& path) {
    if (::access(path.c_str(), F_OK) == 0) {
        return true;
    }
    if (errno == ENOENT) {
        return false;
    }
    return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
}

tl::expected<std::vector<std::string>, ErrorCode> Hf3fsAdapter::ListFiles(
    const std::string& dir) {
    DIR* d = opendir(dir.c_str());
    if (!d) {
        if (errno == ENOENT) {
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    std::vector<std::string> result;

    struct dirent* entry;
    while ((entry = readdir(d)) != nullptr) {
        std::string name = entry->d_name;
        if (name == "." || name == "..") continue;
        if (entry->d_type == DT_DIR) continue;
        if (entry->d_type == DT_UNKNOWN) {
            struct stat st;
            if (::stat((dir + "/" + name).c_str(), &st) == 0 &&
                S_ISDIR(st.st_mode))
                continue;
        }
        result.push_back(name);
    }
    closedir(d);
    return result;
}

tl::expected<int, ErrorCode> Hf3fsAdapter::OpenFile(const std::string& path) {
    int fd = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);

    if (hf3fs_reg_fd(fd, 0) > 0) {
        close(fd);
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    return fd;
}

tl::expected<int, ErrorCode> Hf3fsAdapter::OpenExistingFile(
    const std::string& path) {
    int fd;
    do {
        fd = open(path.c_str(), O_RDWR | O_CLOEXEC);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) {
        return tl::make_unexpected(errno == ENOENT ? ErrorCode::FILE_NOT_FOUND
                                                   : ErrorCode::FILE_OPEN_FAIL);
    }
    if (hf3fs_reg_fd(fd, 0) > 0) {
        close(fd);
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    return fd;
}

tl::expected<void, ErrorCode> Hf3fsAdapter::CloseFile(int fd) {
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_INVALID_HANDLE);
    hf3fs_dereg_fd(fd);
    if (close(fd) != 0) {
        return tl::make_unexpected(ErrorCode::FILE_INVALID_HANDLE);
    }
    return {};
}

tl::expected<void, ErrorCode> Hf3fsAdapter::PreallocateFile(
    const std::string& path, uint64_t size) {
    int fd = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);

    int rc = fallocate(fd, 0, 0, static_cast<off_t>(size));
    if (rc != 0) {
        rc = ftruncate(fd, static_cast<off_t>(size));
    }
    int saved_errno = errno;
    close(fd);

    if (rc != 0) {
        errno = saved_errno;
        LOG(ERROR) << "Failed to preallocate DFS file " << path
                   << ", size=" << size << ", error=" << strerror(errno);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

int Hf3fsAdapter::WaitForCqe(struct hf3fs_ior* ior, struct hf3fs_cqe* cqe) {
    const int64_t timeout_sec = IoTimeoutSec();
    if (timeout_sec <= 0) {
        return hf3fs_wait_for_ios(ior, cqe, 1, 1, nullptr);
    }
    struct timespec abs_timeout;
    if (clock_gettime(CLOCK_REALTIME, &abs_timeout) != 0) {
        return hf3fs_wait_for_ios(ior, cqe, 1, 1, nullptr);
    }
    abs_timeout.tv_sec += timeout_sec;
    return hf3fs_wait_for_ios(ior, cqe, 1, 1, &abs_timeout);
}

// Whether an I/O error indicates the 3fs mount went away (hung daemon,
// remount, connection loss) rather than a caller bug. Only mount-level
// errors justify dropping every thread's USRBIO resources.
bool Hf3fsAdapter::IsMountLevelError(int err) {
    switch (err) {
        case EIO:
        case ENOTCONN:
        case ESTALE:
        case ECONNRESET:
        case ETIMEDOUT:
        case EPIPE:
        case EPROTO:
        case ESHUTDOWN:
            return true;
        default:
            // EINVAL (bad args), EBADF (fd not registered), EACCES (wrong
            // open mode), EAGAIN (ring full) are caller errors.
            return false;
    }
}

void Hf3fsAdapter::InvalidateResourcesOnMountFailure() {
    LOG(WARNING)
        << "hf3fs I/O failed with a mount-level error; invalidating USRBIO "
           "resources. Threads will re-create them against the current "
           "mount on their next I/O.";
    resource_manager_->InvalidateAllResources();
}

tl::expected<size_t, ErrorCode> Hf3fsAdapter::WriteAt(int fd, const iovec* iov,
                                                      int iovcnt,
                                                      int64_t offset) {
    if (fd < 0 || offset < 0 || iovcnt < 0 || (iovcnt > 0 && iov == nullptr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (int i = 0; i < iovcnt; ++i) {
        if (!iov[i].iov_base && iov[i].iov_len > 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    auto* resource = resource_manager_->getThreadResource();
    if (!resource || !resource->initialized) {
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    size_t total_length = 0;
    for (int i = 0; i < iovcnt; ++i) total_length += iov[i].iov_len;
    if (total_length == 0) return size_t{0};

    auto& threefs_iov = resource->iov_;
    auto& ior_write = resource->ior_write_;
    size_t total_written = 0;
    size_t remaining = total_length;
    int iov_idx = 0;
    size_t iov_off = 0;
    off_t current_offset = static_cast<off_t>(offset);
    int io_error = 0;

    while (remaining > 0) {
        size_t chunk = std::min(remaining, resource->config_.iov_size);
        size_t copied = 0;
        char* dest = reinterpret_cast<char*>(threefs_iov.base);
        while (copied < chunk && iov_idx < iovcnt) {
            if (iov_off >= iov[iov_idx].iov_len) {
                ++iov_idx;
                iov_off = 0;
                continue;
            }
            size_t n = std::min(chunk - copied, iov[iov_idx].iov_len - iov_off);
            memcpy(dest + copied,
                   static_cast<char*>(iov[iov_idx].iov_base) + iov_off, n);
            copied += n;
            iov_off += n;
        }
        if (copied == 0) break;

        int ret =
            hf3fs_prep_io(&ior_write, &threefs_iov, false, threefs_iov.base, fd,
                          current_offset, copied, nullptr);
        if (ret < 0) {
            io_error = -ret;
            break;
        }
        ret = hf3fs_submit_ios(&ior_write);
        if (ret < 0) {
            io_error = -ret;
            break;
        }
        struct hf3fs_cqe cqe;
        ret = WaitForCqe(&ior_write, &cqe);
        // ret == 0 is a timeout: cqe was never filled, so it must be
        // checked before touching cqe.result.
        if (ret <= 0 || cqe.result < 0) {
            io_error = (ret == 0) ? ETIMEDOUT : (ret < 0 ? -ret : -cqe.result);
            break;
        }

        size_t bytes_written = cqe.result;
        if (bytes_written == 0) break;
        total_written += bytes_written;
        current_offset += bytes_written;
        remaining -= bytes_written;
        if (bytes_written < copied) break;
    }

    if (total_written != total_length) {
        if (io_error != 0 && IsMountLevelError(io_error)) {
            InvalidateResourcesOnMountFailure();
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return total_written;
}

tl::expected<size_t, ErrorCode> Hf3fsAdapter::ReadAt(int fd, iovec* iov,
                                                     int iovcnt,
                                                     int64_t offset) {
    if (fd < 0 || offset < 0 || iovcnt < 0 || (iovcnt > 0 && iov == nullptr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (int i = 0; i < iovcnt; ++i) {
        if (!iov[i].iov_base && iov[i].iov_len > 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    auto* resource = resource_manager_->getThreadResource();
    if (!resource || !resource->initialized) {
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    size_t total_length = 0;
    for (int i = 0; i < iovcnt; ++i) total_length += iov[i].iov_len;
    if (total_length == 0) return size_t{0};

    auto& threefs_iov = resource->iov_;
    auto& ior_read = resource->ior_read_;
    size_t total_read = 0;
    size_t remaining = total_length;
    int iov_idx = 0;
    size_t iov_off = 0;
    off_t current_offset = static_cast<off_t>(offset);
    int io_error = 0;

    while (remaining > 0) {
        size_t chunk = std::min(remaining, resource->config_.iov_size);
        int ret = hf3fs_prep_io(&ior_read, &threefs_iov, true, threefs_iov.base,
                                fd, current_offset, chunk, nullptr);
        if (ret < 0) {
            io_error = -ret;
            break;
        }
        ret = hf3fs_submit_ios(&ior_read);
        if (ret < 0) {
            io_error = -ret;
            break;
        }
        struct hf3fs_cqe cqe;
        ret = WaitForCqe(&ior_read, &cqe);
        // ret == 0 is a timeout: cqe was never filled, so it must be
        // checked before touching cqe.result.
        if (ret <= 0 || cqe.result < 0) {
            io_error = (ret == 0) ? ETIMEDOUT : (ret < 0 ? -ret : -cqe.result);
            break;
        }

        size_t bytes_read = cqe.result;
        if (bytes_read == 0) break;

        size_t to_copy = bytes_read;
        char* src = reinterpret_cast<char*>(threefs_iov.base);
        while (to_copy > 0 && iov_idx < iovcnt) {
            if (iov_off >= iov[iov_idx].iov_len) {
                ++iov_idx;
                iov_off = 0;
                continue;
            }
            size_t n = std::min(to_copy, iov[iov_idx].iov_len - iov_off);
            memcpy(static_cast<char*>(iov[iov_idx].iov_base) + iov_off, src, n);
            src += n;
            to_copy -= n;
            total_read += n;
            remaining -= n;
            current_offset += n;
            iov_off += n;
        }
        if (bytes_read < chunk) break;
    }

    if (total_read != total_length) {
        if (io_error != 0 && IsMountLevelError(io_error)) {
            InvalidateResourcesOnMountFailure();
        }
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return total_read;
}

}  // namespace mooncake
