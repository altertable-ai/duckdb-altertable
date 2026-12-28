add_subdirectory(storage)

add_library(
  altertable_ext_library OBJECT
  altertable_connection.cpp
  altertable_connection_config.cpp
  altertable_execute.cpp
  altertable_extension.cpp
  altertable_insert.cpp
  altertable_optimizer.cpp
  altertable_scanner.cpp
  altertable_storage.cpp
  altertable_utils.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:altertable_ext_library>
    PARENT_SCOPE)
