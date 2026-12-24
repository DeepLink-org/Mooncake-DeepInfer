#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <mutex>
#include <thread>
#include <hf3fs_usrbio.h>

namespace mooncake {

// Forward declaration of USRBIOResourceManager
struct Hf3fsConfig {
    // 3FS cluster related parameters

    // USRBIO related parameters
    std::string mount_root = "/";  // Mount point root directory
    size_t iov_size = 32 << 20;    // Shared memory size (32MB)
    size_t ior_entries = 16;       // Maximum number of requests in IO ring
    //`0` for no control with I/O depth.
    // If greater than 0, then only when `io_depth` I/O requests are in queue,
    // they will be issued to server as a batch. If smaller than 0, then USRBIO
    // will wait for at most `-io_depth` I/O requests are in queue and issue
    // them in one batch. If io_depth is 0, then USRBIO will issue all the
    // prepared I/O requests to server ASAP.
    size_t io_depth = 0;  // IO batch processing depth
    int ior_timeout = 0;  // IO timeout (milliseconds)
    // Bounded wait for one USRBIO CQE and for USRBIO setup (iovcreate/
    // iorcreate), in seconds. Zero keeps the historical unbounded waits.
    int64_t io_timeout_sec = 0;
};

class USRBIOResourceManager {
   public:
    USRBIOResourceManager();

    void setDefaultParams(const Hf3fsConfig &config) {
        default_config_ = config;
    }

    struct ThreadUSRBIOResource *getThreadResource(const Hf3fsConfig &config);

    struct ThreadUSRBIOResource *getThreadResource() {
        return getThreadResource(default_config_);
    }

    // Invalidate every thread's USRBIO resources. Each thread's next
    // getThreadResource() observes the new epoch and re-Creates its iov/ior
    // against the (new) mount. Never destroys another thread's resources, so
    // it is safe to call while other threads are blocked in I/O: they fail
    // their bounded wait, and rebuild on the next call.
    void InvalidateAllResources() { epoch_.fetch_add(1, std::memory_order_acq_rel); }

    // Current epoch, for the per-thread cache validation.
    uint64_t epoch() const {
        return epoch_.load(std::memory_order_acquire);
    }

    ~USRBIOResourceManager();

   private:
    USRBIOResourceManager(const USRBIOResourceManager &) = delete;
    USRBIOResourceManager &operator=(const USRBIOResourceManager &) = delete;
    Hf3fsConfig default_config_;

    // Unique across manager lifetimes, including reuse of the same address.
    const uint64_t cache_id_;

    // Bumped by InvalidateAllResources(); a mismatch invalidates the
    // thread-local fast path so the next lookup re-Initializes.
    std::atomic<uint64_t> epoch_{0};

    // Thread resources map protection lock
    std::mutex resource_map_mutex;

    // ThreadID to resource mapping
    std::unordered_map<std::thread::id,
                       std::unique_ptr<struct ThreadUSRBIOResource>>
        thread_resources;
};

// Thread level USRBIO resource structure
struct ThreadUSRBIOResource {
    // USRBIO resources
    struct hf3fs_iov iov_;
    struct hf3fs_ior ior_read_;
    struct hf3fs_ior ior_write_;

    // Resource initialization status
    bool initialized;

    // Resource belongs to parameters
    Hf3fsConfig config_;

    ThreadUSRBIOResource() : initialized(false) {}

    // Initialize resource
    bool Initialize(const Hf3fsConfig &config);

    // Cleanup resource
    void Cleanup();

    ~ThreadUSRBIOResource() { Cleanup(); }
};

}  // namespace mooncake
