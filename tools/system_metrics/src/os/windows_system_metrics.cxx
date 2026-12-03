/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

#include "windows_system_metrics.hxx"

#include <cstdint>
#include <limits>
#include <system_error>

#if defined(_WIN32)

#ifndef NOMINMAX
#define NOMINMAX
#endif
#define WIN32_LEAN_AND_MEAN
#include <windows.h>

#include <psapi.h>
#include <tlhelp32.h>

namespace system_metrics
{

namespace
{

class SystemConstants
{
public:
  [[nodiscard]] static auto instance() -> const SystemConstants&
  {
    static SystemConstants instance;
    return instance;
  }

  const std::uint64_t boot_time;

protected:
  SystemConstants()
    : boot_time(get_boot_time())
  {
  }

  static auto get_boot_time() -> std::uint64_t
  {
    ULONGLONG tick_count = GetTickCount64();
    FILETIME ft_now{};
    GetSystemTimeAsFileTime(&ft_now);

    ULARGE_INTEGER uli_now{};
    uli_now.LowPart = ft_now.dwLowDateTime;
    uli_now.HighPart = ft_now.dwHighDateTime;

    ULONGLONG now_millis = uli_now.QuadPart / 10000ULL;
    ULONGLONG boot_millis = now_millis - tick_count;

    // Convert from Windows epoch (1601-01-01) to Unix epoch (1970-01-01)
    constexpr ULONGLONG windows_to_unix_epoch_millis = 11644473600000ULL;
    return (boot_millis - windows_to_unix_epoch_millis) / 1000ULL;
  }
};

inline auto
filetime2msec(FILETIME ft) -> std::uint64_t
{
  ULARGE_INTEGER uli{};
  uli.LowPart = ft.dwLowDateTime;
  uli.HighPart = ft.dwHighDateTime;
  return uli.QuadPart / 10000ULL;
}

inline auto
filetime2unix_msec(FILETIME ft) -> std::uint64_t
{
  constexpr ULONGLONG windows_to_unix_epoch_millis = 11644473600000ULL;
  return filetime2msec(ft) - windows_to_unix_epoch_millis;
}

} // namespace

auto
windows_system_metrics::get_system_boot_time() const -> std::uint64_t
{
  return SystemConstants::instance().boot_time;
}

auto
windows_system_metrics::get_logical_cpu_count() const -> std::uint32_t
{
  const DWORD count = GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
  return count > 0 ? static_cast<std::uint32_t>(count) : std::numeric_limits<std::uint32_t>::max();
}

auto
windows_system_metrics::get_system_cpu() const -> system_cpu_t
{
  // GetSystemTimes is documented to report only the calling thread's processor group when there is
  // more than one (see its Remarks), so the whole machine cannot be measured.
  if (GetActiveProcessorGroupCount() > 1) {
    return system_cpu_t{};
  }
  FILETIME idle_time{};
  FILETIME kernel_time{};
  FILETIME user_time{};
  if (!GetSystemTimes(&idle_time, &kernel_time, &user_time)) {
    DWORD error = GetLastError();
    throw std::system_error(static_cast<int>(error),
                            std::system_category(),
                            "GetSystemTimes failed in windows_system_metrics::get_system_cpu");
  }
  // Kernel time includes idle time.
  const auto total = filetime2msec(kernel_time) + filetime2msec(user_time);
  const auto idle = filetime2msec(idle_time);
  system_cpu_t result{};
  result.busy = total > idle ? total - idle : 0;
  result.total = total;
  return result;
}

auto
windows_system_metrics::get_proc_cpu(sm_pid_t pid) const -> proc_cpu_t
{
  HANDLE hProcess =
    OpenProcess(PROCESS_QUERY_INFORMATION | PROCESS_VM_READ, FALSE, static_cast<DWORD>(pid));
  if (hProcess == NULL) {
    DWORD error = GetLastError();
    throw std::system_error(static_cast<int>(error),
                            std::system_category(),
                            "OpenProcess failed in windows_system_metrics::get_proc_cpu");
  }

  FILETIME CreationTime{};
  FILETIME ExitTime{};
  FILETIME KernelTime{};
  FILETIME UserTime{};

  BOOL result = GetProcessTimes(hProcess, &CreationTime, &ExitTime, &KernelTime, &UserTime);
  if (!result) {
    DWORD error = GetLastError();
    CloseHandle(hProcess);
    throw std::system_error(static_cast<int>(error),
                            std::system_category(),
                            "GetProcessTimes failed in windows_system_metrics::get_proc_cpu");
  }

  CloseHandle(hProcess);

  std::uint64_t start_time = filetime2unix_msec(CreationTime);
  std::uint64_t user = filetime2msec(UserTime);
  std::uint64_t sys = filetime2msec(KernelTime);

  return { start_time, user, sys };
}

namespace
{

std::uint64_t
get_process_virtual_size(HANDLE hProcess)
{
  SYSTEM_INFO si{};
  GetSystemInfo(&si);

  auto* addr = static_cast<std::uint8_t*>(si.lpMinimumApplicationAddress);
  auto* maxAddr = static_cast<std::uint8_t*>(si.lpMaximumApplicationAddress);

  std::uint64_t total = 0;
  MEMORY_BASIC_INFORMATION mbi;

  while (addr < maxAddr) {
    if (VirtualQueryEx(hProcess, addr, &mbi, sizeof(mbi)) == 0) {
      break;
    }

    if (mbi.State == MEM_COMMIT || mbi.State == MEM_RESERVE) {
      total += static_cast<std::uint64_t>(mbi.RegionSize);
    }

    addr += mbi.RegionSize;
  }

  return total;
}

} // namespace

auto
windows_system_metrics::get_proc_memory(sm_pid_t pid) const -> proc_mem_t
{
  proc_mem_t procmem{};

  HANDLE hProcess =
    OpenProcess(PROCESS_QUERY_INFORMATION | PROCESS_VM_READ, FALSE, static_cast<DWORD>(pid));
  if (hProcess == NULL) {
    const auto err = ::GetLastError();
    throw std::system_error(static_cast<int>(err), std::system_category(), "OpenProcess failed");
  }

  PROCESS_MEMORY_COUNTERS pmc{};
  if (!GetProcessMemoryInfo(hProcess, &pmc, sizeof(pmc))) {
    const auto err = ::GetLastError();
    CloseHandle(hProcess);
    throw std::system_error(
      static_cast<int>(err), std::system_category(), "GetProcessMemoryInfo failed");
  }
  procmem.size = get_process_virtual_size(hProcess);
  procmem.resident = pmc.WorkingSetSize;
  procmem.page_faults = pmc.PageFaultCount;

  CloseHandle(hProcess);
  return procmem;
}

void
windows_system_metrics::iterate_proc_threads(sm_pid_t pid, IterateThreadCallback callback)
{
  HANDLE hProcess =
    OpenProcess(PROCESS_QUERY_INFORMATION | PROCESS_VM_READ, FALSE, static_cast<DWORD>(pid));
  if (hProcess == NULL) {
    return;
  }

  HANDLE hSnapshot = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
  if (hSnapshot == INVALID_HANDLE_VALUE) {
    CloseHandle(hProcess);
    return;
  }

  THREADENTRY32 te{};
  te.dwSize = sizeof(te);

  if (!Thread32First(hSnapshot, &te)) {
    CloseHandle(hSnapshot);
    CloseHandle(hProcess);
    return;
  }

  DWORD target_pid = static_cast<DWORD>(pid);

  do {
    if (te.th32OwnerProcessID == target_pid) {
      HANDLE hThread = OpenThread(THREAD_QUERY_INFORMATION, FALSE, te.th32ThreadID);
      if (hThread == NULL) {
        // Unable to open thread; skip this thread instead of reporting
        // sentinel CPU times, which could overflow in consumers.
        continue;
      }

      FILETIME CreationTime{};
      FILETIME ExitTime{};
      FILETIME KernelTime{};
      FILETIME UserTime{};

      if (GetThreadTimes(hThread, &CreationTime, &ExitTime, &KernelTime, &UserTime)) {
        std::uint64_t user = filetime2msec(UserTime) * 1000ULL;
        std::uint64_t sys = filetime2msec(KernelTime) * 1000ULL;
        callback(te.th32ThreadID, user, sys);
      }

      CloseHandle(hThread);
    }
  } while (Thread32Next(hSnapshot, &te));

  CloseHandle(hSnapshot);
  CloseHandle(hProcess);
}

} // namespace system_metrics

#else

namespace system_metrics
{

auto
windows_system_metrics::get_system_boot_time() const -> std::uint64_t
{
  return 0;
}

auto
windows_system_metrics::get_logical_cpu_count() const -> std::uint32_t
{
  return std::numeric_limits<std::uint32_t>::max();
}

auto
windows_system_metrics::get_proc_cpu(sm_pid_t /*pid*/) const -> proc_cpu_t
{
  return proc_cpu_t{};
}

auto
windows_system_metrics::get_system_cpu() const -> system_cpu_t
{
  return system_cpu_t{};
}

auto
windows_system_metrics::get_proc_memory(sm_pid_t /*pid*/) const -> proc_mem_t
{
  return proc_mem_t{};
}

void
windows_system_metrics::iterate_proc_threads(sm_pid_t /*pid*/, IterateThreadCallback /*callback*/)
{
}

} // namespace system_metrics

#endif
