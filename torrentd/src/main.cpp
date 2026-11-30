#include <libtorrent/add_torrent_params.hpp>
#include <libtorrent/alert_types.hpp>
#include <libtorrent/bencode.hpp>
#include <libtorrent/create_torrent.hpp>
#include <libtorrent/hex.hpp>
#include <libtorrent/magnet_uri.hpp>
#include <libtorrent/read_resume_data.hpp>
#include <libtorrent/session.hpp>
#include <libtorrent/session_params.hpp>
#include <libtorrent/settings_pack.hpp>
#include <libtorrent/torrent_handle.hpp>
#include <libtorrent/torrent_info.hpp>
#include <libtorrent/torrent_status.hpp>
#include <libtorrent/write_resume_data.hpp>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <poll.h>
#include <set>
#include <sstream>
#include <string>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/un.h>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace fs = std::filesystem;
using json = nlohmann::json;
using Clock = std::chrono::steady_clock;

namespace {

std::atomic<bool> g_stop{false};
int g_wake_fd = -1;

void signal_handler(int) {
    g_stop.store(true, std::memory_order_relaxed);
    if (g_wake_fd >= 0) {
        uint64_t one = 1;
        [[maybe_unused]] ssize_t n = ::write(g_wake_fd, &one, sizeof(one));
    }
}

std::string env_str(const char* name, const std::string& def = "") {
    const char* v = std::getenv(name);
    return v ? std::string(v) : def;
}

int env_int(const char* name, int def) {
    const char* v = std::getenv(name);
    if (!v || !*v) return def;
    try { return std::stoi(v); } catch (...) { return def; }
}

double env_double(const char* name, double def) {
    const char* v = std::getenv(name);
    if (!v || !*v) return def;
    try { return std::stod(v); } catch (...) { return def; }
}

bool is_valid_hash(const std::string& s) {
    if (s.size() != 40) return false;
    for (unsigned char c : s) {
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')))
            return false;
    }
    return true;
}

std::string to_lower(std::string s) {
    for (char& c : s) {
        if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    }
    return s;
}

std::string hash_hex(const lt::info_hash_t& ih) {
    std::ostringstream oss;
    oss << ih.v1;
    return to_lower(oss.str());
}

std::string base64_encode(const std::vector<uint8_t>& in) {
    static constexpr char kTable[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve(((in.size() + 2) / 3) * 4);
    size_t i = 0;
    while (i + 2 < in.size()) {
        uint32_t v = (uint32_t(in[i]) << 16) | (uint32_t(in[i + 1]) << 8) | uint32_t(in[i + 2]);
        out.push_back(kTable[(v >> 18) & 63]);
        out.push_back(kTable[(v >> 12) & 63]);
        out.push_back(kTable[(v >> 6) & 63]);
        out.push_back(kTable[v & 63]);
        i += 3;
    }
    if (i < in.size()) {
        uint32_t v = uint32_t(in[i]) << 16;
        if (i + 1 < in.size()) v |= uint32_t(in[i + 1]) << 8;
        out.push_back(kTable[(v >> 18) & 63]);
        out.push_back(kTable[(v >> 12) & 63]);
        out.push_back((i + 1 < in.size()) ? kTable[(v >> 6) & 63] : '=');
        out.push_back('=');
    }
    return out;
}

std::string encode_bitfield_b64(const lt::typed_bitfield<lt::piece_index_t>& pieces) {
    const int n = pieces.size();
    std::vector<uint8_t> bytes((n + 7) / 8, 0);
    for (int i = 0; i < n; ++i) {
        if (pieces.get_bit(lt::piece_index_t{i})) {
            bytes[i / 8] |= static_cast<uint8_t>(0x80u >> (i % 8));
        }
    }
    return base64_encode(bytes);
}

bool atomic_write_file(const fs::path& target, const char* data, size_t len) {
    fs::path tmp = target;
    tmp += ".tmp";
    {
        std::ofstream ofs(tmp, std::ios::binary | std::ios::trunc);
        if (!ofs) return false;
        ofs.write(data, static_cast<std::streamsize>(len));
        ofs.flush();
        if (!ofs) return false;
    }
    std::error_code ec;
    fs::rename(tmp, target, ec);
    if (ec) {
        fs::remove(tmp, ec);
        return false;
    }
    return true;
}

bool path_within_dir(const fs::path& root, const fs::path& candidate) {
    std::error_code ec;
    fs::path norm = fs::weakly_canonical(candidate, ec);
    if (ec) return false;
    std::string r = root.string();
    std::string c = norm.string();
    if (!r.empty() && r.back() != '/') r.push_back('/');
    return c.rfind(r, 0) == 0;
}

struct WarmConfig {
    int64_t head_bytes = 0;
    int64_t max_bytes = 0;
    Clock::time_point until{};
    int priority = 0;
};

struct TorrentJob {
    std::string info_hash;
    lt::torrent_handle handle;
    std::set<int> selected;
    int primary = 0;
    std::unordered_map<int, int64_t> offsets;
    bool configured = false;
    std::unordered_set<int> deadlines;
    std::optional<WarmConfig> warm;
    std::string error;
    int eof_streak = 0;
    Clock::time_point recheck_until{};
    std::optional<int> last_download_limit;
    bool metadata_announced = false;
};

struct MetadataProbe {
    lt::torrent_handle handle;
    Clock::time_point until{};
};

struct ClientConn {
    int fd = -1;
    std::string in_buf;
    std::string out_buf;
    bool subscribed = false;
};

class TorrentDaemon {
public:
    TorrentDaemon(const fs::path& cache_dir, const fs::path& socket_path)
        : cache_dir_(fs::weakly_canonical(cache_dir)),
          socket_path_(socket_path) {
        fs::create_directories(cache_dir_);
        cache_dir_ = fs::canonical(cache_dir_);

        interface_ = env_str("TORRENT_INTERFACE", "");
        listen_port_ = env_int("TORRENT_LISTEN_PORT", 6882);
        bg_limit_bps_ = static_cast<int>(env_double("BACKGROUND_LIMIT_MBPS", 0.0) * 1024.0 * 1024.0);
        min_free_bytes_ = static_cast<uint64_t>(env_double("CACHE_MIN_FREE_GB", 50.0) * 1e9);

        lt::settings_pack sp;
        sp.set_bool(lt::settings_pack::enable_dht, true);
        sp.set_bool(lt::settings_pack::enable_lsd, false);
        sp.set_bool(lt::settings_pack::enable_upnp, false);
        sp.set_bool(lt::settings_pack::enable_natpmp, false);
        sp.set_int(lt::settings_pack::connections_limit, env_int("TORRENT_CONNECTIONS", 600));
        sp.set_int(lt::settings_pack::active_downloads, env_int("TORRENT_ACTIVE_DOWNLOADS", 3));
        sp.set_int(lt::settings_pack::active_seeds, 0);
        sp.set_int(lt::settings_pack::active_limit, 24);
        sp.set_int(lt::settings_pack::alert_mask,
                   lt::alert_category::status |
                   lt::alert_category::storage |
                   lt::alert_category::error |
                   lt::alert_category::piece_progress);
        sp.set_int(lt::settings_pack::alert_queue_size, 4096);
        apply_interface_settings(sp);

        session_ = std::make_unique<lt::session>(sp);
        session_->set_alert_notify([this]() {
            if (g_wake_fd >= 0) {
                uint64_t one = 1;
                [[maybe_unused]] ssize_t n = ::write(g_wake_fd, &one, sizeof(one));
            }
        });

        setup_socket();
        check_storage();
    }

    ~TorrentDaemon() {
        shutdown();
        for (auto& c : clients_) {
            if (c.fd >= 0) ::close(c.fd);
        }
        if (listen_fd_ >= 0) ::close(listen_fd_);
        std::error_code ec;
        fs::remove(socket_path_, ec);
    }

    void run() {
        auto last_stats = Clock::now();
        auto last_storage = Clock::now();
        auto last_resume = Clock::now();
        auto last_piece_flush = Clock::now();

        while (!g_stop.load(std::memory_order_relaxed)) {
            std::vector<pollfd> pfds;
            pfds.reserve(2 + clients_.size());
            pfds.push_back({g_wake_fd, POLLIN, 0});
            pfds.push_back({listen_fd_, POLLIN, 0});
            for (const auto& c : clients_) {
                short ev = POLLIN;
                if (!c.out_buf.empty()) ev |= POLLOUT;
                pfds.push_back({c.fd, ev, 0});
            }

            int timeout_ms = pending_pieces_.empty() ? 500 : 50;
            int ret = ::poll(pfds.data(), pfds.size(), timeout_ms);
            if (ret < 0 && errno != EINTR) {
                std::cerr << "torrentd: poll error: " << std::strerror(errno) << "\n";
                break;
            }

            if (pfds[0].revents & POLLIN) {
                uint64_t val = 0;
                while (::read(g_wake_fd, &val, sizeof(val)) > 0) {}
            }

            if (pfds[1].revents & POLLIN) {
                accept_clients();
            }

            for (size_t i = 0; i < clients_.size(); ) {
                short rev = pfds[2 + i].revents;
                bool dead = (rev & (POLLERR | POLLHUP | POLLNVAL)) != 0;
                if (!dead && (rev & POLLIN)) {
                    if (!read_client(clients_[i])) dead = true;
                }
                if (!dead && (rev & POLLOUT)) {
                    if (!flush_client(clients_[i])) dead = true;
                }
                if (dead) {
                    ::close(clients_[i].fd);
                    clients_.erase(clients_.begin() + static_cast<ptrdiff_t>(i));
                } else {
                    ++i;
                }
            }

            drain_alerts();

            auto now = Clock::now();
            if (!pending_pieces_.empty() && now - last_piece_flush >= std::chrono::milliseconds(50)) {
                flush_piece_events();
                last_piece_flush = now;
            }
            if (now - last_storage >= std::chrono::seconds(5)) {
                check_storage();
                check_probes_and_warm(now);
                last_storage = now;
            }
            if (now - last_stats >= std::chrono::seconds(1)) {
                emit_stats_if_active();
                last_stats = now;
            }
            if (now - last_resume >= std::chrono::seconds(60)) {
                save_all_resume_data();
                last_resume = now;
            }
        }
    }

private:
    void apply_interface_settings(lt::settings_pack& sp) {
        if (!interface_.empty()) {
            sp.set_str(lt::settings_pack::outgoing_interfaces, interface_);
            sp.set_str(lt::settings_pack::listen_interfaces,
                       interface_ + ":" + std::to_string(listen_port_));
        } else {
            sp.set_str(lt::settings_pack::listen_interfaces,
                       "0.0.0.0:" + std::to_string(listen_port_));
        }
    }

    void setup_socket() {
        fs::create_directories(socket_path_.parent_path());
        std::error_code ec;
        fs::remove(socket_path_, ec);

        listen_fd_ = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (listen_fd_ < 0) {
            throw std::runtime_error("socket() failed: " + std::string(std::strerror(errno)));
        }

        sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        std::string sp = socket_path_.string();
        if (sp.size() >= sizeof(addr.sun_path)) {
            throw std::runtime_error("socket path too long: " + sp);
        }
        std::strncpy(addr.sun_path, sp.c_str(), sizeof(addr.sun_path) - 1);

        if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            throw std::runtime_error("bind() failed: " + std::string(std::strerror(errno)));
        }
        ::chmod(sp.c_str(), 0666);
        if (::listen(listen_fd_, 16) < 0) {
            throw std::runtime_error("listen() failed: " + std::string(std::strerror(errno)));
        }
        std::cerr << "torrentd: listening on " << sp << " (libtorrent " << lt::version()
                  << ", port " << listen_port_ << ")\n";
    }

    void accept_clients() {
        while (true) {
            int fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                break;
            }
            clients_.push_back(ClientConn{fd, {}, {}, false});
        }
    }

    bool read_client(ClientConn& c) {
        char buf[16384];
        bool eof = false;
        while (true) {
            ssize_t n = ::read(c.fd, buf, sizeof(buf));
            if (n > 0) {
                c.in_buf.append(buf, static_cast<size_t>(n));
                if (c.in_buf.size() > 4 * 1024 * 1024) return false;
            } else if (n == 0) {
                eof = true;
                break;
            } else {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                return false;
            }
        }
        size_t pos = 0;
        while ((pos = c.in_buf.find('\n')) != std::string::npos) {
            std::string line = c.in_buf.substr(0, pos);
            c.in_buf.erase(0, pos + 1);
            if (line.empty()) continue;
            handle_line(c, line);
        }
        if (eof) {
            flush_client(c);
            return false;
        }
        return true;
    }

    bool flush_client(ClientConn& c) {
        while (!c.out_buf.empty()) {
            ssize_t n = ::write(c.fd, c.out_buf.data(), c.out_buf.size());
            if (n > 0) {
                c.out_buf.erase(0, static_cast<size_t>(n));
            } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                break;
            } else {
                return false;
            }
        }
        return true;
    }

    void queue_send(ClientConn& c, const json& msg) {
        std::string payload = msg.dump();
        payload.push_back('\n');
        if (c.out_buf.size() + payload.size() > 8 * 1024 * 1024) return;
        c.out_buf.append(payload);
        flush_client(c);
    }

    void broadcast_event(const json& ev) {
        std::string payload = ev.dump();
        payload.push_back('\n');
        for (auto& c : clients_) {
            if (!c.subscribed) continue;
            if (c.out_buf.size() + payload.size() > 8 * 1024 * 1024) continue;
            c.out_buf.append(payload);
            flush_client(c);
        }
    }

    void handle_line(ClientConn& c, const std::string& line) {
        json req;
        try {
            req = json::parse(line);
        } catch (const std::exception& e) {
            queue_send(c, {{"error", std::string("invalid JSON: ") + e.what()}});
            return;
        }
        json id = req.contains("id") ? req["id"] : json(nullptr);
        std::string cmd = req.value("cmd", "");
        try {
            json res = dispatch(c, cmd, req);
            queue_send(c, {{"id", id}, {"ok", true}, {"result", res}});
        } catch (const std::exception& e) {
            queue_send(c, {{"id", id}, {"ok", false}, {"error", e.what()}});
        }
    }

    std::vector<int> deadline_plan(TorrentJob& job, int file_idx, int64_t offset, int64_t ahead_bytes) {
        lt::torrent_status st = job.handle.status();
        if (!st.has_metadata) return {};
        auto ti = job.handle.torrent_file();
        if (!ti) return {};
        const auto& fs = ti->files();
        if (!job.selected.count(file_idx) || file_idx < 0 || file_idx >= fs.num_files()) {
            throw std::runtime_error("file is not selected");
        }
        int64_t fsize = fs.file_size(lt::file_index_t{file_idx});
        if (fsize <= 0) return {};
        offset = std::clamp<int64_t>(offset, 0, fsize - 1);
        int64_t foff = fs.file_offset(lt::file_index_t{file_idx});
        int64_t plen = ti->piece_length();
        int first = static_cast<int>((foff + offset) / plen);
        int file_last = static_cast<int>((foff + fsize - 1) / plen);
        int span = std::max<int>(2, static_cast<int>(ahead_bytes / plen));
        int last = std::min(file_last, first + span);

        std::vector<int> out;
        out.push_back(first);

        // Only MP4/MOV containers may place moov metadata at EOF.
        // Requesting the tail of an MKV on exFAT (no sparse files) forces a multi-hundred-MB zero-fill stall!
        std::string fpath = to_lower(fs.file_path(lt::file_index_t{file_idx}));
        bool needs_tail = fpath.ends_with(".mp4") || fpath.ends_with(".m4v") || fpath.ends_with(".mov");
        int tail_first = file_last + 1;
        if (needs_tail) {
            tail_first = static_cast<int>((foff + std::max<int64_t>(0, fsize - 1024 * 1024)) / plen);
            for (int p = tail_first; p <= file_last; ++p) {
                if (p != first) out.push_back(p);
            }
        }
        for (int p = first + 1; p <= last; ++p) {
            if (p < tail_first) out.push_back(p);
        }
        return out;
    }

    void save_torrent_file(const std::string& digest, std::shared_ptr<const lt::torrent_info> ti) {
        if (!ti) return;
        fs::path target = cache_dir_ / (digest + ".torrent");
        std::error_code ec;
        if (fs::exists(target, ec)) return;
        try {
            lt::create_torrent ct(*ti);
            std::vector<char> buf;
            lt::bencode(std::back_inserter(buf), ct.generate());
            atomic_write_file(target, buf.data(), buf.size());
        } catch (...) {}
    }

    void apply_warm_window(TorrentJob& job) {
        auto ti = job.handle.torrent_file();
        if (!ti || !job.warm) return;
        const auto& fs = ti->files();
        int idx = job.primary;
        if (idx < 0 || idx >= fs.num_files()) return;
        int64_t size = fs.file_size(lt::file_index_t{idx});
        int64_t start = fs.file_offset(lt::file_index_t{idx});
        int64_t plen = ti->piece_length();
        int64_t head = std::min(size, job.warm->head_bytes);

        std::set<int> pieces;
        int h0 = static_cast<int>(start / plen);
        int h1 = static_cast<int>((start + std::max<int64_t>(1, head) - 1) / plen);
        for (int p = h0; p <= h1; ++p) pieces.insert(p);

        int t0 = static_cast<int>((start + std::max<int64_t>(0, size - 1024 * 1024)) / plen);
        int t1 = static_cast<int>((start + std::max<int64_t>(1, size) - 1) / plen);
        for (int p = t0; p <= t1; ++p) pieces.insert(p);

        job.handle.clear_piece_deadlines();
        std::vector<lt::download_priority_t> prios(static_cast<size_t>(ti->num_pieces()), lt::dont_download);
        if (static_cast<int64_t>(pieces.size()) * plen <= job.warm->max_bytes) {
            for (int p : pieces) {
                prios[static_cast<size_t>(p)] = lt::top_priority;
                job.handle.set_piece_deadline(lt::piece_index_t{p}, 0);
            }
        } else {
            job.handle.pause();
        }
        job.handle.prioritize_pieces(prios);
        job.deadlines.clear();
        for (int p : pieces) job.deadlines.insert(p);
    }

    void apply_window(TorrentJob& job, int file_idx, int64_t offset, int64_t ahead_bytes = 32 * 1024 * 1024) {
        if (job.warm) return;
        if (!job.handle.status().has_metadata) return;
        auto ti = job.handle.torrent_file();
        if (!ti) return;
        const auto& fs = ti->files();
        if (!job.selected.count(file_idx) || file_idx < 0 || file_idx >= fs.num_files()) {
            throw std::runtime_error("file is not selected");
        }
        int64_t size = fs.file_size(lt::file_index_t{file_idx});
        if (size <= 0) return;
        offset = std::clamp<int64_t>(offset, 0, size - 1);

        bool tail_probe = (size > 1024 * 1024 && offset >= size - 1024 * 1024);
        if (!tail_probe && job.primary != file_idx) {
            job.primary = file_idx;
            std::vector<lt::download_priority_t> fprios(static_cast<size_t>(fs.num_files()), lt::dont_download);
            for (int idx : job.selected) {
                fprios[static_cast<size_t>(idx)] = (idx == job.primary) ? lt::top_priority : lt::low_priority;
            }
            job.handle.prioritize_files(fprios);
        }
        if (!tail_probe) {
            job.offsets[file_idx] = offset;
        }
        auto wanted = deadline_plan(job, file_idx, offset, ahead_bytes);
        if (tail_probe) {
            auto primary_plan = deadline_plan(job, job.primary, job.offsets[job.primary], ahead_bytes);
            std::unordered_set<int> seen(wanted.begin(), wanted.end());
            for (int p : primary_plan) {
                if (seen.insert(p).second) wanted.push_back(p);
            }
        }
        std::unordered_set<int> wanted_set(wanted.begin(), wanted.end());
        for (int p : job.deadlines) {
            if (!wanted_set.count(p)) {
                job.handle.reset_piece_deadline(lt::piece_index_t{p});
            }
        }
        job.deadlines.clear();
        for (size_t rank = 0; rank < wanted.size(); ++rank) {
            int p = wanted[rank];
            if (!job.handle.have_piece(lt::piece_index_t{p})) {
                job.handle.set_piece_deadline(lt::piece_index_t{p}, static_cast<int>(rank * 200));
                job.deadlines.insert(p);
            }
        }
    }

    void apply_selection(TorrentJob& job) {
        if (!job.handle.status().has_metadata) return;
        auto ti = job.handle.torrent_file();
        if (!ti) return;
        const auto& fs = ti->files();
        const int nfiles = fs.num_files();
        if (job.selected.empty()) throw std::runtime_error("no files selected");
        for (int idx : job.selected) {
            if (idx < 0 || idx >= nfiles) throw std::runtime_error("selected file index out of bounds");
        }
        if (!job.selected.count(job.primary)) {
            job.primary = *job.selected.begin();
            job.handle.clear_piece_deadlines();
            job.deadlines.clear();
        }
        for (int i = 0; i < nfiles; ++i) {
            fs::path p = cache_dir_ / fs.file_path(lt::file_index_t{i});
            if (!path_within_dir(cache_dir_, p)) {
                session_->remove_torrent(job.handle);
                throw std::runtime_error("torrent file path escapes cache directory");
            }
        }
        job.error.clear();
        if (!job.warm) {
            std::vector<lt::download_priority_t> fprios(static_cast<size_t>(nfiles), lt::dont_download);
            for (int idx : job.selected) {
                fprios[static_cast<size_t>(idx)] = (idx == job.primary) ? lt::top_priority : lt::low_priority;
            }
            job.handle.prioritize_files(fprios);
        }
        job.handle.set_flags(lt::torrent_flags::sequential_download);
        save_torrent_file(job.info_hash, ti);
        job.configured = true;

        if (!job.metadata_announced) {
            job.metadata_announced = true;
            broadcast_event(build_metadata_event(job));
        }

        if (job.warm) {
            apply_warm_window(job);
        } else {
            apply_window(job, job.primary, job.offsets[job.primary]);
        }
    }

    json build_files_json(const TorrentJob& job, const lt::torrent_info& ti, const std::vector<int64_t>& progress) {
        const auto& fs = ti.files();
        json arr = json::array();
        for (int i = 0; i < fs.num_files(); ++i) {
            lt::file_index_t fi{i};
            arr.push_back({
                {"index", i},
                {"path", (cache_dir_ / fs.file_path(fi)).string()},
                {"length", fs.file_size(fi)},
                {"offset", fs.file_offset(fi)},
                {"completed", i < static_cast<int>(progress.size()) ? progress[static_cast<size_t>(i)] : 0},
                {"selected", job.selected.count(i) > 0}
            });
        }
        return arr;
    }

    json build_metadata_event(const TorrentJob& job) {
        auto ti = job.handle.torrent_file();
        std::vector<int64_t> progress;
        job.handle.file_progress(progress, lt::torrent_handle::piece_granularity);
        return {
            {"event", "metadata_ready"},
            {"info_hash", job.info_hash},
            {"piece_length", ti ? ti->piece_length() : 0},
            {"num_pieces", ti ? ti->num_pieces() : 0},
            {"files", ti ? build_files_json(job, *ti, progress) : json::array()}
        };
    }

    json build_status_json(TorrentJob& job, bool include_bitfield) {
        lt::status_flags_t flags = include_bitfield
            ? (lt::torrent_handle::query_pieces | lt::torrent_handle::query_name)
            : lt::torrent_handle::query_name;
        lt::torrent_status st = job.handle.status(flags);
        json files = json::array();
        int64_t total_selected = 0;
        int piece_length = 0;
        int num_pieces = 0;
        if (st.has_metadata) {
            if (!job.configured) {
                try {
                    apply_selection(job);
                } catch (const std::exception& e) {
                    job.error = e.what();
                    job.configured = true;
                    job.handle.pause();
                }
            }
            if (auto ti = job.handle.torrent_file()) {
                piece_length = ti->piece_length();
                num_pieces = ti->num_pieces();
                std::vector<int64_t> progress;
                job.handle.file_progress(progress, lt::torrent_handle::piece_granularity);
                files = build_files_json(job, *ti, progress);
                const auto& fs = ti->files();
                for (int idx : job.selected) {
                    if (idx >= 0 && idx < fs.num_files()) total_selected += fs.file_size(lt::file_index_t{idx});
                }
            }
        }

        bool checking = (st.state == lt::torrent_status::checking_files ||
                         st.state == lt::torrent_status::checking_resume_data ||
                         Clock::now() < job.recheck_until);

        std::string err = !job.error.empty() ? job.error : (st.errc ? st.errc.message() : "");
        if (to_lower(err) == "end of file") {
            job.eof_streak++;
            if (job.eof_streak < 5) {
                try {
                    job.handle.clear_error();
                    if ((st.flags & lt::torrent_flags::paused) != lt::torrent_flags_t{}) {
                        job.handle.resume();
                    }
                } catch (...) {}
                err.clear();
            }
        } else {
            job.eof_streak = 0;
        }

        bool paused = (st.flags & lt::torrent_flags::paused) != lt::torrent_flags_t{};
        std::string state_str = !err.empty() ? "error"
                              : paused ? "paused"
                              : (st.is_finished && !checking) ? "complete"
                              : checking ? "checking"
                              : !st.has_metadata ? "fetching"
                              : "active";

        json out = {
            {"info_hash", job.info_hash},
            {"status", state_str},
            {"error", err},
            {"has_metadata", st.has_metadata},
            {"checking", checking},
            {"piece_length", piece_length},
            {"num_pieces", num_pieces},
            {"total_bytes", total_selected},
            {"completed_bytes", st.total_wanted_done},
            {"download_bps", st.download_payload_rate},
            {"peers", st.num_peers},
            {"seeds", st.num_seeds},
            {"primary", job.primary},
            {"files", files}
        };
        if (include_bitfield && st.has_metadata) {
            out["bitfield_b64"] = encode_bitfield_b64(st.pieces);
        }
        return out;
    }

    void finish_probe(const std::string& digest) {
        auto it = probes_.find(digest);
        if (it == probes_.end()) return;
        lt::torrent_handle h = it->second.handle;
        probes_.erase(it);
        bool ready = h.is_valid() && h.status().has_metadata;
        if (ready) {
            save_torrent_file(digest, h.torrent_file());
        }
        if (h.is_valid()) {
            session_->remove_torrent(h);
        }
        probe_cooldowns_[digest] = Clock::now();
        if (probe_cooldowns_.size() > 512) {
            probe_cooldowns_.erase(probe_cooldowns_.begin());
        }
        broadcast_event({
            {"event", "probe_finished"},
            {"info_hash", digest},
            {"ready", ready}
        });
    }

    json cmd_probe_metadata(const json& req) {
        std::string digest = to_lower(req.value("info_hash", ""));
        if (!is_valid_hash(digest)) throw std::runtime_error("invalid info_hash");
        fs::path cached = cache_dir_ / (digest + ".torrent");
        std::error_code ec;
        if (fs::exists(cached, ec)) return {{"phase", "ready"}};
        if (auto it = jobs_.find(digest); it != jobs_.end()) {
            return {{"phase", it->second.handle.status().has_metadata ? "ready" : "pending"}};
        }
        if (auto it = probes_.find(digest); it != probes_.end()) {
            if (it->second.handle.status().has_metadata) {
                finish_probe(digest);
                return {{"phase", "ready"}};
            }
            return {{"phase", "pending"}};
        }
        if (auto it = probe_cooldowns_.find(digest); it != probe_cooldowns_.end()) {
            if (Clock::now() - it->second < std::chrono::seconds(60)) {
                return {{"phase", "failed"}};
            }
        }
        if (probes_.size() >= 6 || storage_paused_) {
            return {{"phase", "busy"}};
        }
        lt::add_torrent_params p = lt::parse_magnet_uri("magnet:?xt=urn:btih:" + digest);
        p.save_path = cache_dir_.string();
        p.flags &= ~lt::torrent_flags::paused;
        p.flags &= ~lt::torrent_flags::auto_managed;
        p.flags |= lt::torrent_flags::upload_mode;
        if (req.contains("trackers") && req["trackers"].is_array()) {
            for (const auto& t : req["trackers"]) {
                if (t.is_string()) p.trackers.push_back(t.get<std::string>());
            }
        }
        lt::torrent_handle h = session_->add_torrent(std::move(p));
        h.set_max_connections(16);
        int timeout_s = std::clamp(req.value("timeout_s", 15), 3, 45);
        probes_[digest] = MetadataProbe{h, Clock::now() + std::chrono::seconds(timeout_s)};
        return {{"phase", "pending"}};
    }

    json cmd_add_torrent(const json& req) {
        std::string digest = to_lower(req.value("info_hash", ""));
        if (!is_valid_hash(digest)) throw std::runtime_error("invalid info_hash");
        std::set<int> selected;
        if (req.contains("file_indexes") && req["file_indexes"].is_array()) {
            for (const auto& v : req["file_indexes"]) {
                int idx = v.get<int>();
                if (idx < 0) throw std::runtime_error("negative file index");
                selected.insert(idx);
            }
        } else {
            selected.insert(req.value("file_index", 0));
        }
        if (selected.empty()) selected.insert(0);

        if (probes_.count(digest)) {
            finish_probe(digest);
        }

        if (auto it = jobs_.find(digest); it != jobs_.end()) {
            TorrentJob& job = it->second;
            bool was_warm = job.warm.has_value();
            if (!req.value("warm", false) && was_warm) {
                job.warm.reset();
                job.configured = false;
            }
            for (int idx : selected) job.selected.insert(idx);
            if (req.contains("primary") && req["primary"].is_number_integer()) {
                int p = req["primary"].get<int>();
                if (job.selected.count(p)) job.primary = p;
            }
            apply_selection(job);
            if (!job.warm) {
                job.handle.resume();
            }
            return build_status_json(job, true);
        }

        lt::add_torrent_params params = lt::parse_magnet_uri("magnet:?xt=urn:btih:" + digest);
        fs::path cached_torrent = cache_dir_ / (digest + ".torrent");
        std::error_code ec;
        if (fs::exists(cached_torrent, ec)) {
            try {
                params.ti = std::make_shared<lt::torrent_info>(cached_torrent.string());
            } catch (...) {
                fs::remove(cached_torrent, ec);
            }
        }

        fs::path resume_path = cache_dir_ / (digest + ".fastresume");
        if (fs::exists(resume_path, ec)) {
            try {
                std::ifstream ifs(resume_path, std::ios::binary);
                std::vector<char> buf((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
                lt::add_torrent_params restored = lt::read_resume_data(buf);
                std::string rhash = restored.ti ? hash_hex(restored.ti->info_hashes())
                                                : hash_hex(restored.info_hashes);
                if (rhash == digest) {
                    if (params.ti) restored.ti = params.ti;
                    params = std::move(restored);
                }
            } catch (...) {}
        }

        params.save_path = cache_dir_.string();
        params.flags &= ~lt::torrent_flags::paused;
        params.flags &= ~lt::torrent_flags::auto_managed;
        params.flags &= ~lt::torrent_flags::sequential_download;

        if (req.contains("trackers") && req["trackers"].is_array()) {
            for (const auto& t : req["trackers"]) {
                if (t.is_string()) params.trackers.push_back(t.get<std::string>());
            }
        }

        int primary = req.value("primary", *selected.begin());
        if (!selected.count(primary)) primary = *selected.begin();
        bool is_warm = req.value("warm", false);

        if (params.ti) {
            int nf = params.ti->num_files();
            params.file_priorities.assign(static_cast<size_t>(nf), lt::dont_download);
            if (!is_warm) {
                for (int idx : selected) {
                    if (idx >= 0 && idx < nf) {
                        params.file_priorities[static_cast<size_t>(idx)] =
                            (idx == primary) ? lt::top_priority : lt::low_priority;
                    }
                }
            }
        } else {
            int max_idx = *selected.rbegin();
            params.file_priorities.assign(static_cast<size_t>(max_idx + 1), lt::dont_download);
            if (!is_warm) {
                for (int idx : selected) {
                    params.file_priorities[static_cast<size_t>(idx)] = lt::top_priority;
                }
            }
        }

        lt::torrent_handle h = session_->add_torrent(std::move(params));
        h.set_max_connections(80);

        TorrentJob job;
        job.info_hash = digest;
        job.handle = h;
        job.selected = std::move(selected);
        job.primary = primary;
        job.offsets[primary] = 0;
        if (is_warm) {
            WarmConfig wc;
            wc.head_bytes = req.value("warm_head_bytes", int64_t(8 * 1024 * 1024));
            wc.max_bytes = req.value("warm_max_bytes", int64_t(16 * 1024 * 1024));
            wc.until = Clock::now() + std::chrono::seconds(req.value("warm_seconds", 45));
            wc.priority = req.value("priority", 0);
            job.warm = wc;
        }

        auto [it, _] = jobs_.emplace(digest, std::move(job));
        apply_selection(it->second);
        apply_focus();
        return build_status_json(it->second, true);
    }

    void cmd_discard_file(TorrentJob& job, int index) {
        if (!job.selected.count(index)) return;
        job.selected.erase(index);
        job.offsets.erase(index);
        lt::torrent_status st = job.handle.status(lt::torrent_handle::query_pieces);
        if (!st.has_metadata || job.selected.empty()) return;
        auto ti = job.handle.torrent_file();
        if (!ti) return;
        const auto& fs = ti->files();
        if (index < 0 || index >= fs.num_files()) return;

        fs::path target = cache_dir_ / fs.file_path(lt::file_index_t{index});
        if (!path_within_dir(cache_dir_, target)) return;

        int64_t plen = ti->piece_length();
        int64_t start = fs.file_offset(lt::file_index_t{index});
        int64_t len = fs.file_size(lt::file_index_t{index});
        lt::typed_bitfield<lt::piece_index_t> have = st.pieces;
        int p0 = static_cast<int>(start / plen);
        int p1 = static_cast<int>((start + std::max<int64_t>(1, len) - 1) / plen);
        for (int p = p0; p <= p1 && p < have.size(); ++p) {
            have.clear_bit(lt::piece_index_t{p});
        }

        if (job.primary == index) job.primary = *job.selected.begin();

        lt::add_torrent_params p;
        p.ti = std::const_pointer_cast<lt::torrent_info>(ti);
        p.save_path = cache_dir_.string();
        p.have_pieces = have;
        p.flags &= ~lt::torrent_flags::paused;
        p.flags &= ~lt::torrent_flags::auto_managed;
        p.flags &= ~lt::torrent_flags::sequential_download;
        for (const auto& tr : job.handle.trackers()) p.trackers.push_back(tr.url);
        p.file_priorities.assign(static_cast<size_t>(fs.num_files()), lt::dont_download);
        for (int idx : job.selected) {
            p.file_priorities[static_cast<size_t>(idx)] = (idx == job.primary) ? lt::top_priority : lt::low_priority;
        }

        session_->remove_torrent(job.handle);
        std::error_code ec;
        fs::remove(target, ec);
        fs::remove(cache_dir_ / (job.info_hash + ".fastresume"), ec);
        resume_pending_.erase(job.info_hash);

        job.handle = session_->add_torrent(std::move(p));
        job.handle.set_max_connections(80);
        job.configured = false;
        job.deadlines.clear();
        job.last_download_limit.reset();
        apply_selection(job);
    }

    json dispatch(ClientConn& c, const std::string& cmd, const json& req) {
        if (cmd == "subscribe") {
            c.subscribed = true;
            return {{"subscribed", true}};
        }
        if (cmd == "ping") {
            return {
                {"version", std::string("libtorrent ") + lt::version()},
                {"listen_port", listen_port_},
                {"active", jobs_.size()},
                {"probes", probes_.size()},
                {"storage_paused", storage_paused_}
            };
        }
        if (cmd == "set_listen_port") {
            int port = req.value("port", 0);
            if (port <= 0 || port > 65535) throw std::runtime_error("invalid port");
            if (port != listen_port_) {
                listen_port_ = port;
                lt::settings_pack sp;
                apply_interface_settings(sp);
                session_->apply_settings(sp);
                std::cerr << "torrentd: live-updated listen port to " << listen_port_ << "\n";
                broadcast_event({{"event", "listen_port"}, {"port", listen_port_}});
            }
            return {{"listen_port", listen_port_}};
        }
        if (cmd == "probe_metadata") return cmd_probe_metadata(req);
        if (cmd == "add_torrent") return cmd_add_torrent(req);
        if (cmd == "set_focus") {
            focus_.clear();
            if (req.contains("hashes") && req["hashes"].is_array()) {
                for (const auto& h : req["hashes"]) {
                    if (h.is_string()) focus_.insert(to_lower(h.get<std::string>()));
                }
            }
            if (req.contains("bg_limit_bps") && req["bg_limit_bps"].is_number_integer()) {
                bg_limit_bps_ = req["bg_limit_bps"].get<int>();
            }
            apply_focus();
            return {{"ok", true}};
        }
        if (cmd == "list_torrents") {
            json arr = json::array();
            for (auto& [hash, job] : jobs_) {
                arr.push_back(build_status_json(job, false));
            }
            return arr;
        }
        if (cmd == "torrent_files") {
            std::string digest = to_lower(req.value("info_hash", ""));
            if (!is_valid_hash(digest)) throw std::runtime_error("invalid info_hash");
            fs::path tpath = cache_dir_ / (digest + ".torrent");
            lt::torrent_info ti(tpath.string());
            const auto& fs = ti.files();
            json arr = json::array();
            for (int i = 0; i < fs.num_files(); ++i) {
                lt::file_index_t fi{i};
                arr.push_back({
                    {"index", i},
                    {"path", (cache_dir_ / fs.file_path(fi)).string()},
                    {"length", fs.file_size(fi)},
                    {"offset", fs.file_offset(fi)}
                });
            }
            return arr;
        }

        std::string digest = to_lower(req.value("info_hash", ""));
        auto it = jobs_.find(digest);
        if (it == jobs_.end()) throw std::runtime_error("download not found");
        TorrentJob& job = it->second;

        if (cmd == "get_status") {
            return build_status_json(job, req.value("bitfield", true));
        }
        if (cmd == "select_files") {
            std::set<int> sel;
            for (const auto& v : req.at("file_indexes")) sel.insert(v.get<int>());
            if (sel.empty()) throw std::runtime_error("empty file_indexes");
            job.selected = std::move(sel);
            if (req.contains("primary") && req["primary"].is_number_integer()) {
                int p = req["primary"].get<int>();
                if (job.selected.count(p)) job.primary = p;
            }
            apply_selection(job);
            return {{"ok", true}};
        }
        if (cmd == "set_window") {
            int idx = req.value("file_index", job.primary);
            int64_t offset = req.value("offset", int64_t(0));
            int64_t ahead = req.value("ahead_bytes", int64_t(32 * 1024 * 1024));
            apply_window(job, idx, offset, ahead);
            return {{"ok", true}};
        }
        if (cmd == "pause") {
            job.handle.pause();
            return {{"ok", true}};
        }
        if (cmd == "resume") {
            if (job.warm) {
                job.warm.reset();
                job.configured = false;
                apply_selection(job);
            }
            job.handle.resume();
            job.handle.force_reannounce();
            job.handle.force_dht_announce();
            return {{"ok", true}};
        }
        if (cmd == "recheck") {
            job.handle.force_recheck();
            job.handle.resume();
            job.configured = false;
            job.deadlines.clear();
            job.recheck_until = Clock::now() + std::chrono::seconds(1);
            return {{"ok", true}};
        }
        if (cmd == "discard_file") {
            cmd_discard_file(job, req.at("file_index").get<int>());
            return {{"ok", true}};
        }
        if (cmd == "remove_torrent") {
            bool del_files = req.value("delete_files", false);
            session_->remove_torrent(job.handle, del_files ? lt::session::delete_files : lt::remove_flags_t{});
            jobs_.erase(it);
            resume_pending_.erase(digest);
            std::error_code ec;
            fs::remove(cache_dir_ / (digest + ".fastresume"), ec);
            return {{"removed", digest}};
        }
        throw std::runtime_error("unknown command: " + cmd);
    }

    void drain_alerts() {
        std::vector<lt::alert*> alerts;
        session_->pop_alerts(&alerts);
        for (lt::alert* a : alerts) {
            if (auto* pf = lt::alert_cast<lt::piece_finished_alert>(a)) {
                std::string digest = hash_hex(pf->handle.info_hashes());
                pending_pieces_[digest].push_back(static_cast<int>(pf->piece_index));
            } else if (auto* mr = lt::alert_cast<lt::metadata_received_alert>(a)) {
                std::string digest = hash_hex(mr->handle.info_hashes());
                if (probes_.count(digest)) {
                    finish_probe(digest);
                } else if (auto it = jobs_.find(digest); it != jobs_.end() && !it->second.configured) {
                    try {
                        apply_selection(it->second);
                    } catch (const std::exception& e) {
                        it->second.error = e.what();
                        it->second.configured = true;
                        it->second.handle.pause();
                        broadcast_event({{"event", "error"}, {"info_hash", digest}, {"message", e.what()}});
                    }
                }
            } else if (auto* tf = lt::alert_cast<lt::torrent_finished_alert>(a)) {
                std::string digest = hash_hex(tf->handle.info_hashes());
                if (auto it = jobs_.find(digest); it != jobs_.end()) {
                    broadcast_event({{"event", "torrent_finished"}, {"info_hash", digest}});
                }
            } else if (auto* te = lt::alert_cast<lt::torrent_error_alert>(a)) {
                std::string digest = hash_hex(te->handle.info_hashes());
                broadcast_event({{"event", "error"}, {"info_hash", digest}, {"message", te->error.message()}});
            } else if (auto* sr = lt::alert_cast<lt::save_resume_data_alert>(a)) {
                std::string digest = hash_hex(sr->handle.info_hashes());
                resume_pending_.erase(digest);
                if (jobs_.count(digest)) {
                    auto buf = lt::write_resume_data_buf(sr->params);
                    atomic_write_file(cache_dir_ / (digest + ".fastresume"), buf.data(), buf.size());
                }
            } else if (auto* srf = lt::alert_cast<lt::save_resume_data_failed_alert>(a)) {
                std::string digest = hash_hex(srf->handle.info_hashes());
                resume_pending_.erase(digest);
            }
        }
    }

    void flush_piece_events() {
        for (auto& [digest, pieces] : pending_pieces_) {
            if (pieces.empty()) continue;
            broadcast_event({
                {"event", "pieces"},
                {"info_hash", digest},
                {"pieces", pieces}
            });
        }
        pending_pieces_.clear();
    }

    void check_probes_and_warm(Clock::time_point now) {
        std::vector<std::string> done_probes;
        for (auto& [digest, probe] : probes_) {
            lt::torrent_status st = probe.handle.status();
            if (st.has_metadata || st.errc || now >= probe.until) {
                done_probes.push_back(digest);
            }
        }
        for (const auto& d : done_probes) finish_probe(d);

        for (auto& [digest, job] : jobs_) {
            if (!job.configured && job.handle.status().has_metadata) {
                try {
                    apply_selection(job);
                } catch (const std::exception& e) {
                    job.error = e.what();
                    job.configured = true;
                    job.handle.pause();
                }
            }
            if (job.warm) {
                bool all_have = job.configured && !job.deadlines.empty() &&
                    std::all_of(job.deadlines.begin(), job.deadlines.end(),
                                [&](int p) { return job.handle.have_piece(lt::piece_index_t{p}); });
                bool preempted = !focus_.empty() && !focus_.count(digest);
                if (now >= job.warm->until || all_have || preempted) {
                    job.handle.pause();
                }
            }
        }
        apply_focus();
    }

    void emit_stats_if_active() {
        if (jobs_.empty()) return;
        json list = json::array();
        for (auto& [digest, job] : jobs_) {
            list.push_back(build_status_json(job, false));
        }
        broadcast_event({{"event", "stats"}, {"torrents", list}});
    }

    void apply_focus() {
        for (auto& [digest, job] : jobs_) {
            int wanted = (!focus_.empty() && !focus_.count(digest)) ? bg_limit_bps_ : 0;
            if (job.warm && job.warm->priority < 2) {
                wanted = (wanted > 0) ? std::min(wanted, 1024 * 1024) : (1024 * 1024);
            }
            if (!job.last_download_limit || *job.last_download_limit != wanted) {
                job.handle.set_download_limit(wanted > 0 ? wanted : -1);
                job.last_download_limit = wanted;
            }
        }
    }

    void check_storage() {
        struct statvfs sv{};
        if (::statvfs(cache_dir_.c_str(), &sv) != 0) return;
        uint64_t free_bytes = static_cast<uint64_t>(sv.f_bavail) * static_cast<uint64_t>(sv.f_frsize);
        if (free_bytes < min_free_bytes_ && !storage_paused_) {
            session_->pause();
            storage_paused_ = true;
            std::cerr << "torrentd: disk reserve reached; downloads paused\n";
            broadcast_event({{"event", "storage_paused"}, {"paused", true}, {"free_bytes", free_bytes}});
        } else if (storage_paused_ && free_bytes >= min_free_bytes_ + 256ULL * 1024 * 1024) {
            session_->resume();
            storage_paused_ = false;
            std::cerr << "torrentd: disk space recovered; downloads resumed\n";
            broadcast_event({{"event", "storage_paused"}, {"paused", false}, {"free_bytes", free_bytes}});
        }
    }

    void save_all_resume_data() {
        for (auto& [digest, job] : jobs_) {
            if (!resume_pending_.count(digest) && job.handle.status().has_metadata) {
                job.handle.save_resume_data(lt::torrent_handle::save_info_dict);
                resume_pending_.insert(digest);
            }
        }
    }

    void shutdown() {
        if (!session_) return;
        session_->pause();
        save_all_resume_data();
        auto deadline = Clock::now() + std::chrono::seconds(3);
        while (!resume_pending_.empty() && Clock::now() < deadline) {
            drain_alerts();
            ::usleep(30000);
        }
        session_.reset();
    }

    fs::path cache_dir_;
    fs::path socket_path_;
    std::string interface_;
    int listen_port_ = 6882;
    int bg_limit_bps_ = 0;
    uint64_t min_free_bytes_ = 0;
    bool storage_paused_ = false;

    int listen_fd_ = -1;
    std::vector<ClientConn> clients_;
    std::unique_ptr<lt::session> session_;
    std::unordered_map<std::string, TorrentJob> jobs_;
    std::unordered_map<std::string, MetadataProbe> probes_;
    std::unordered_map<std::string, Clock::time_point> probe_cooldowns_;
    std::unordered_set<std::string> focus_;
    std::unordered_set<std::string> resume_pending_;
    std::unordered_map<std::string, std::vector<int>> pending_pieces_;
};

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) {
        std::cerr << "usage: torrentd <cache_dir> <socket_path>\n";
        return 2;
    }

    g_wake_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (g_wake_fd < 0) {
        std::cerr << "eventfd() failed\n";
        return 1;
    }

    struct sigaction sa{};
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    ::sigaction(SIGTERM, &sa, nullptr);
    ::sigaction(SIGINT, &sa, nullptr);
    ::signal(SIGPIPE, SIG_IGN);

    try {
        TorrentDaemon daemon(argv[1], argv[2]);
        daemon.run();
    } catch (const std::exception& e) {
        std::cerr << "torrentd fatal: " << e.what() << "\n";
        ::close(g_wake_fd);
        return 1;
    }
    ::close(g_wake_fd);
    return 0;
}
