option(ENABLE_CACHE "Enable cache if available" ON)
if(NOT ENABLE_CACHE)
  return()
endif()

if(NOT DEFINED CACHE_OPTION)
  set(CACHE_OPTION "")
endif()

set(CACHE_OPTION_VALUES "sccache" "ccache")

if(CACHE_OPTION STREQUAL "")
  find_program(SCCACHE_BIN sccache)
  if(SCCACHE_BIN)
    set(CACHE_OPTION "sccache")
    set(CACHE_BINARY ${SCCACHE_BIN})
  else()
    find_program(CCACHE_BIN ccache)
    if(CCACHE_BIN)
      set(CACHE_OPTION "ccache")
      set(CACHE_BINARY ${CCACHE_BIN})
    else()
      set(CACHE_OPTION "none")
      set(CACHE_BINARY "")
    endif()
  endif()
else()
  if(NOT
     CACHE_OPTION
     IN_LIST
     CACHE_OPTION_VALUES)
    message(
      STATUS
        "Using custom compiler cache system: '${CACHE_OPTION}', explicitly supported entries are ${CACHE_OPTION_VALUES}"
    )
  endif()
  find_program(CACHE_BINARY ${CACHE_OPTION})
endif()

if(CACHE_OPTION STREQUAL "none" OR NOT CACHE_BINARY)
  # NOT CACHE_BINARY catches both the empty-string case (auto-detection
  # branch above sets it explicitly) and the "<var>-NOTFOUND" sentinel that
  # find_program writes back to the cache when the requested program is
  # missing on the host. Using STREQUAL "" alone would let the sentinel
  # propagate to CMAKE_*_COMPILER_LAUNCHER and produce "Error 127" at build
  # time.
  message(WARNING "No compiler cache found or enabled; building without compiler cache")
else()
  if(CMAKE_GENERATOR MATCHES "Visual Studio")
    message(WARNING "Compiler cache (sccache/ccache) ignored with Visual Studio generator + MSVC. Use -GNinja instead.")
    return()
  endif()

  message(STATUS "Compiler cache '${CACHE_OPTION}' found at: ${CACHE_BINARY}")
  set(CMAKE_CXX_COMPILER_LAUNCHER ${CACHE_BINARY})
  set(CMAKE_C_COMPILER_LAUNCHER ${CACHE_BINARY})
  if(MSVC AND CMAKE_GENERATOR MATCHES "Ninja")
    # sccache cannot cache /Zi (shared PDB); use /Z7 (embedded debug info) in
    # Debug and RelWithDebInfo, and cover CMake 3.25+ CMP0141 NEW as well.
    # Rewrite /Zi and /ZI to /Z7 in place to preserve /DNDEBUG, /Ob1, /RTC1,
    # and caller-supplied definitions.
    if(NOT DEFINED CMAKE_MSVC_DEBUG_INFORMATION_FORMAT)
      set(CMAKE_MSVC_DEBUG_INFORMATION_FORMAT "$<$<CONFIG:Debug,RelWithDebInfo>:Embedded>")
    endif()
    foreach(_lang C CXX)
      foreach(_cfg DEBUG RELWITHDEBINFO)
        string(REGEX REPLACE "(^|[ \t])[/-]Z[iI]([ \t]|$)" "\\1/Z7\\2"
          CMAKE_${_lang}_FLAGS_${_cfg} "${CMAKE_${_lang}_FLAGS_${_cfg}}")
        string(REGEX REPLACE "(^|[ \t])[/-]Z[iI]([ \t]|$)" "\\1/Z7\\2"
          CMAKE_${_lang}_FLAGS_${_cfg} "${CMAKE_${_lang}_FLAGS_${_cfg}}")
      endforeach()
    endforeach()
    if(NOT DEFINED CMAKE_MSVC_RUNTIME_LIBRARY)
      set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>DLL")
    endif()
  endif()
endif()
