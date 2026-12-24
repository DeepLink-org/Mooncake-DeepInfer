#pragma once

#include <memory>

#include "storage/distributed/fs_adapter.h"

namespace mooncake {

// Forward declarations: avoid including hf3fs/hf3fs.h in the header.
// Full types are only used in hf3fs_adapter.cpp. hf3fs_ior/hf3fs_cqe are
// C structs in the global namespace.
class USRBIOResourceManager;

}  // namespace mooncake

struct hf3fs_ior;
struct hf3fs_cqe;

namespace mooncake {

class Hf3fsAdapter : public FileSystemAdapter {
   public:
    Hf3fsAdapter();
    ~Hf3fsAdapter() override;  // defined in .cpp (needs complete type for
                               // unique_ptr deleter)

    tl::expected<void, ErrorCode> DeleteFile(const std::string& path) override;

    tl::expected<bool, ErrorCode> FileExists(const std::string& path) override;

    tl::expected<std::vector<std::string>, ErrorCode> ListFiles(
        const std::string& dir) override;

    tl::expected<int, ErrorCode> OpenFile(const std::string& path) override;

    tl::expected<int, ErrorCode> OpenExistingFile(
        const std::string& path) override;

    tl::expected<void, ErrorCode> CloseFile(int fd) override;

    tl::expected<void, ErrorCode> PreallocateFile(const std::string& path,
                                                  uint64_t size) override;

    tl::expected<size_t, ErrorCode> WriteAt(int fd, const iovec* iov,
                                            int iovcnt,
                                            int64_t offset) override;

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override;

    bool SupportsBatchIo() const override { return true; }

    // USRBIO fds survive a 3fs remount only after re-registration, and the
    // per-thread iov/ior must be re-created against the new mount. Both are
    // recoverable, so opt into the backend's reopen-and-retry path.
    bool SupportsFdReopen() const override { return true; }

    tl::expected<void, ErrorCode> Init(const std::string& mount_path) override;

    tl::expected<void, ErrorCode> Shutdown() override;

    const char* GetName() const override { return "hf3fs"; }

   private:
    // Bounded wait for one CQE. Returns 0 on timeout, the CQE count
    // otherwise (>= 1 on success, < 0 on error), mirroring
    // hf3fs_wait_for_ios.
    int WaitForCqe(struct hf3fs_ior* ior, struct hf3fs_cqe* cqe);

    // Whether an errno indicates the 3fs mount went away (hung daemon,
    // remount, connection loss) rather than a caller error. Only
    // mount-level errors justify dropping every thread's USRBIO resources.
    static bool IsMountLevelError(int err);

    // Drop every thread's USRBIO resources so the next I/O on each thread
    // re-creates them against the current mount. Called after an I/O error
    // that indicates the mount went away (remount, FUSE abort).
    void InvalidateResourcesOnMountFailure();

    std::unique_ptr<USRBIOResourceManager> resource_manager_;
};

}  // namespace mooncake
