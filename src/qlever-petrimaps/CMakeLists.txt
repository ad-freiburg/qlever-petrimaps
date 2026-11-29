file(GLOB_RECURSE QLEVER_PETRIMAPS_SRC *.cpp)
find_package(PNG REQUIRED)
find_package(ZLIB REQUIRED)

find_path(PROTOZERO_INCLUDE_DIR
	NAMES protozero/types.hpp
)

if (NOT PROTOZERO_INCLUDE_DIR)
	message(FATAL_ERROR
		"protozero headers were not found. "
		"Install protozero, for example: brew install protozero"
	)
endif()

find_path(LIBOSMIUM_INCLUDE_DIR
	NAMES osmium/io/any_output.hpp
)

if (NOT LIBOSMIUM_INCLUDE_DIR)
	message(FATAL_ERROR
		"libosmium headers were not found. "
		"Install libosmium, for example: brew install libosmium"
	)
endif()

set(qlever_petrimaps_main PetriMapsMain.cpp)

list(REMOVE_ITEM QLEVER_PETRIMAPS_SRC ${qlever_petrimaps_main})
list(FILTER QLEVER_PETRIMAPS_SRC EXCLUDE REGEX ".*/tests/.*")

include_directories(
	${QLEVER_PETRIMAPS_INCLUDE_DIR}
	${PNG_INCLUDE_DIRS}_
	${ZLIB_INCLUDE_DIRS}
	${LIBOSMIUM_INCLUDE_DIR}
)

add_executable(qlever-petrimaps ${qlever_petrimaps_main})
add_library(qlever_petrimaps_dep ${QLEVER_PETRIMAPS_SRC})

add_custom_command(
	OUTPUT index.h
	COMMAND cd ${PROJECT_BINARY_DIR}/../web/ && xxd -i index.html > ${CMAKE_CURRENT_BINARY_DIR}/index.h
	DEPENDS "${PROJECT_BINARY_DIR}/../web/index.html"
	VERBATIM
)

add_custom_command(
	OUTPUT example.h
	COMMAND cd ${PROJECT_BINARY_DIR}/../web/ && xxd -i example.html > ${CMAKE_CURRENT_BINARY_DIR}/example.h
	DEPENDS "${PROJECT_BINARY_DIR}/../web/example.html"
	VERBATIM
)

add_custom_command(
	OUTPUT style.h
	COMMAND cd ${PROJECT_BINARY_DIR}/../web/ && cat style.css | sed -e "s/^\\s*//g" -e "s/\\s\\+/ /g" | tr -d '\\n' > build.css && xxd -i build.css > ${CMAKE_CURRENT_BINARY_DIR}/style.h
	DEPENDS "${PROJECT_BINARY_DIR}/../web/style.css"
	VERBATIM
)

add_custom_command(
	OUTPUT build.h
	COMMAND cd ${PROJECT_BINARY_DIR}/../web/ && java -jar closurec/compiler.jar -W QUIET -O SIMPLE leaflet.js NonTiledLayer.js themelayer.js script.js > build.js && xxd -i build.js > ${CMAKE_CURRENT_BINARY_DIR}/build.h && rm build.js
	DEPENDS "${PROJECT_BINARY_DIR}/../web/themelayer.js" "${PROJECT_BINARY_DIR}/../web/script.js" "${PROJECT_BINARY_DIR}/../web/leaflet.js" "${PROJECT_BINARY_DIR}/../web/leaflet-heat.js"
	VERBATIM
)

add_custom_target(htmlfiles DEPENDS index.h example.h build.h style.h)

add_dependencies(qlever_petrimaps_dep htmlfiles)

target_link_libraries(qlever_petrimaps_dep PUBLIC
	pb_util_xml
	${ZLIB_LIBRARIES}
)

target_link_libraries(qlever-petrimaps qlever_petrimaps_dep 3rdparty_dep pb_util pb_util_geo pb_util_json pb_util_http ${PNG_LIBRARIES} -lpthread -lcurl)

add_subdirectory(tests)
