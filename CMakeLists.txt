cmake_minimum_required(VERSION 3.20)
set(TARGET_NAME altertable)
project(${TARGET_NAME})

# Arrow Flight SQL requires C++17
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(OPENSSL_USE_STATIC_LIBS TRUE)

find_package(OpenSSL REQUIRED)
find_package(Arrow REQUIRED CONFIG)
find_package(ArrowFlight REQUIRED CONFIG)
find_package(ArrowFlightSql REQUIRED CONFIG)

if(NOT MSVC)
  add_compile_options(-Wno-pedantic -Wno-sign-compare -Wno-unused-variable)
endif()

# Prefer shared Arrow libs; fall back to static (vcpkg static triplets)
if(TARGET Arrow::arrow_shared)
  set(ARROW_LIB Arrow::arrow_shared)
else()
  set(ARROW_LIB Arrow::arrow_static)
endif()
if(TARGET ArrowFlight::arrow_flight_shared)
  set(ARROW_FLIGHT_LIB ArrowFlight::arrow_flight_shared)
else()
  set(ARROW_FLIGHT_LIB ArrowFlight::arrow_flight_static)
endif()
if(TARGET ArrowFlightSql::arrow_flight_sql_shared)
  set(ARROW_FLIGHT_SQL_LIB ArrowFlightSql::arrow_flight_sql_shared)
else()
  set(ARROW_FLIGHT_SQL_LIB ArrowFlightSql::arrow_flight_sql_static)
endif()

# Static Arrow Flight does not always propagate gRPC through CMake; link it
# explicitly for static triplets.
set(ALTERTABLE_LIBS ${ARROW_LIB} ${ARROW_FLIGHT_LIB} ${ARROW_FLIGHT_SQL_LIB})
if(NOT TARGET ArrowFlight::arrow_flight_shared)
  find_package(gRPC CONFIG REQUIRED)
  list(APPEND ALTERTABLE_LIBS gRPC::grpc++ gRPC::grpc)
endif()

include_directories(src/include)
add_subdirectory(src)

# Sources live in OBJECT libraries, which compile Arrow headers before the final
# link. Linking Arrow::* here propagates its include directories and compile
# definitions, notably ARROW_STATIC on MSVC + vcpkg static triplets: without it,
# headers use dllimport while static arrow.lib provides plain symbols -> LNK2019
# __imp_*.
foreach(_altertable_objlib altertable_ext_storage altertable_ext_library)
  target_link_libraries(${_altertable_objlib} PUBLIC ${ALTERTABLE_LIBS})
endforeach()

set(PARAMETERS "-no-warnings")
build_static_extension(${TARGET_NAME} ${ALL_OBJECT_FILES})
build_loadable_extension(${TARGET_NAME} ${PARAMETERS} ${ALL_OBJECT_FILES})

foreach(_altertable_target ${TARGET_NAME}_extension
                           ${TARGET_NAME}_loadable_extension)
  target_link_libraries(${_altertable_target} ${OPENSSL_LIBRARIES}
                        ${ALTERTABLE_LIBS})
  if(WIN32)
    target_link_libraries(${_altertable_target} wsock32 ws2_32 wldap32 secur32
                          crypt32)
  endif()
endforeach()
