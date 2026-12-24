#include "hf3fs/hf3fs.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <future>

namespace mooncake {
// ============================================================================
// USRBIO Resource manager Implementation
// ============================================================================
namespace {

// Single-flight guard for bounded USRBIO setup. While a setup attempt is
// stuck in an uncancelable FUSE call on a hung mount, further attempts
// reuse the same helper thread instead of piling up one leaked thread per
// retry. The stuck attempt finishes on its own once the daemon answers or
// the kernel aborts the mount; the next Initialize() then starts fresh.
class SetupSingleFlight {
   public:
    // Runs `setup` on a helper thread and waits up to `timeout_sec`.
    // Returns false on timeout (the helper keeps running detached), true
    // otherwise, with the setup result in `result`.
    bool Run(const std::function<bool()>& setup, int64_t timeout_sec,
             bool* result) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (in_flight_) {
            // A previous attempt is still stuck: do not spawn another
            // helper thread. Report failure; the caller retries later.
            return false;
        }
        std::future<bool> done = std::async(std::launch::async, setup);
        if (done.wait_for(std::chrono::seconds(timeout_sec)) !=
            std::future_status::ready) {
            // Detach: the future's destructor must not block on the
            // uncancelable FUSE call. The helper thread finishes and
            // clears in_flight_ on its own.
            auto* released = new std::future<bool>(std::move(done));
            in_flight_ = true;
            std::thread([this, released]() {
                released->wait();
                delete released;
                std::lock_guard<std::mutex> clear_lock(mutex_);
                in_flight_ = false;
            }).detach();
            return false;
        }
        *result = done.get();
        return true;
    }

   private:
    std::mutex mutex_;
    bool in_flight_ = false;
};

}  // namespace

bool ThreadUSRBIOResource::Initialize(const Hf3fsConfig &config) {
    if (initialized) {
        return true;
    }

    this->config_ = config;

    auto setup = [this, &config]() -> bool {
        // Create shared memory
        int ret = hf3fs_iovcreate(&iov_, config.mount_root.c_str(),
                                  config.iov_size, 0, -1);
        if (ret < 0) {
            return false;
        }

        // Create read I/O ring
        ret = hf3fs_iorcreate4(&ior_read_, config.mount_root.c_str(),
                               config.ior_entries, true, config.io_depth,
                               config.ior_timeout, -1, 0);
        if (ret < 0) {
            hf3fs_iovdestroy(&iov_);
            return false;
        }

        // Create write I/O ring
        ret = hf3fs_iorcreate4(&ior_write_, config.mount_root.c_str(),
                               config.ior_entries, false, config.io_depth,
                               config.ior_timeout, -1, 0);
        if (ret < 0) {
            hf3fs_iordestroy(&ior_read_);
            hf3fs_iovdestroy(&iov_);
            return false;
        }
        return true;
    };

    if (config.io_timeout_sec <= 0) {
        if (!setup()) return false;
    } else {
        // The setup registers the iov/ring with the 3fs daemon through a
        // FUSE symlink, which blocks forever on a hung mount. Bounding the
        // wait turns that hang into an initialization failure that the
        // caller retries on its next I/O. Single-flight caps the leaked
        // helper threads at one while the mount is hung.
        static SetupSingleFlight single_flight;
        bool result = false;
        if (!single_flight.Run(setup, config.io_timeout_sec, &result)) {
            return false;
        }
        if (!result) return false;
    }

    initialized = true;
    return true;
}

void ThreadUSRBIOResource::Cleanup() {
    if (!initialized) {
        return;
    }

    // Destroy USRBIO resources
    hf3fs_iordestroy(&ior_write_);
    hf3fs_iordestroy(&ior_read_);
    hf3fs_iovdestroy(&iov_);

    initialized = false;
}

namespace {
std::atomic<uint64_t> next_manager_id{1};
}  // namespace

USRBIOResourceManager::USRBIOResourceManager()
    : cache_id_(next_manager_id.fetch_add(1, std::memory_order_relaxed)) {}

// Like the I/O using the returned pointer, lookup must not race destruction
// of this manager. TLS borrows resources; it never extends their lifetime.
struct ThreadUSRBIOResource *USRBIOResourceManager::getThreadResource(
    const Hf3fsConfig &config) {
    struct Cache {
        uint64_t manager_id = 0;
        uint64_t epoch = 0;
        ThreadUSRBIOResource *resource = nullptr;
    };
    static thread_local Cache cache;

    const uint64_t epoch = this->epoch();
    // Check the identity before dereferencing the borrowed pointer: a previous
    // manager may have been destroyed, even at the same address as this one.
    // An epoch mismatch means InvalidateAllResources() ran: drop the stale
    // resource so the slow path re-Initializes it against the new mount.
    if (cache.manager_id == cache_id_ && cache.resource) {
        if (cache.epoch == epoch && cache.resource->initialized) {
            return cache.resource;
        }
        std::lock_guard<std::mutex> lock(resource_map_mutex);
        cache.resource->Cleanup();
        cache = {};
    }

    std::lock_guard<std::mutex> lock(resource_map_mutex);
    auto &resource = thread_resources[std::this_thread::get_id()];
    if (!resource) resource = std::make_unique<ThreadUSRBIOResource>();
    // Cleanup() invalidates the fast path. Failed initialization is retried on
    // the next lookup, without caching a partially initialized resource.
    if (!resource->Initialize(config)) return nullptr;
    cache = {cache_id_, epoch, resource.get()};
    return resource.get();
}

USRBIOResourceManager::~USRBIOResourceManager() = default;

}  // namespace mooncake
