/*
 * LSST Data Management System
 * Copyright 2013 LSST Corporation.
 *
 * This product includes software developed by the
 * LSST Project (http://www.lsst.org/).
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the LSST License Statement and
 * the GNU General Public License along with this program.  If not,
 * see <http://www.lsstcorp.org/LegalNotices/>.
 */

#include "partition/CmdLineUtils.h"

#include <cstdlib>
#include <algorithm>
#include <iostream>
#include <set>
#include <sstream>
#include <stdexcept>
#include <vector>
#include "boost/algorithm/string/predicate.hpp"

#include "partition/ConfigParamArrow.h"
#include "partition/ConfigStore.h"
#include "partition/Constants.h"
#include "partition/Exceptions.h"
#include "partition/FileUtils.h"

namespace fs = boost::filesystem;
namespace po = boost::program_options;

namespace lsst::partition {

FieldNameResolver::~FieldNameResolver() { _editor = 0; }

int FieldNameResolver::resolve(std::string const& option, std::string const& value,
                               std::string const& fieldName, bool unique) {
    int i = _editor->getFieldIndex(fieldName);
    if (i < 0) {
        throw std::runtime_error("--" + option + "=\"" + value + "\" specifies an unrecognized field.");
    }
    if (!_fields.insert(i).second && unique) {
        throw std::runtime_error("--" + option + "=\"" + value + "\" specifies a duplicate field.");
    }
    return i;
}

ConfigStore parseCommandLine(po::options_description const& options, int argc, char const* const* argv,
                             char const* help) {
    ConfigStore config;
    // Define common options.
    po::options_description common("\\_____________________ Common", 80);
    common.add_options()("help,h", po::bool_switch()->default_value(false), "Demystify program usage.");
    common.add_options()("verbose,v", po::bool_switch()->default_value(false), "Chatty output.");
    common.add_options()("config-file,c", po::value<std::vector<std::string>>(),
                         "The name of a configuration file containing program option values "
                         "in a JSON-like format. May be specified any number of times. If an "
                         "option is specified more than once, the first specification "
                         "usually takes precedence. Command line options have the highest "
                         "precedence, followed by configuration files, which are parsed in "
                         "the order specified on the command-line and should therefore be "
                         "listed in most to least specific order. Note that the config-file "
                         "option itself is not recognized inside of a configuration file.");
    po::options_description all;
    all.add(common).add(options);
    // Parse command line. Older boost versions (1.41) require the const_cast.
    po::variables_map vm;
    po::store(po::parse_command_line(argc, const_cast<char**>(argv), all), vm);
    po::notify(vm);
    if ((vm.count("help") != 0) && vm["help"].as<bool>()) {
        std::ostringstream oss;
        oss << argv[0] << " [options]\n\n" << help << "\n" << all << std::endl;
        throw ExitOnHelp(oss.str());
    }
    // Parse configuration files, if any.
    if (vm.count("config-file") != 0) {
        for (auto&& f : vm["config-file"].as<std::vector<std::string>>()) {
            config.parse(f);
        }
    }
    // Add command-line parameters to the configuration as well
    config.add(vm);
    return config;
}

namespace {
std::string const trim(std::string const& s) {
    static char const* const WS = "\t\n\r ";
    size_t i = s.find_first_not_of(WS);
    if (i == std::string::npos) {
        return std::string();
    }
    return s.substr(i, s.find_last_not_of(WS) - i + 1);
}
}  // namespace

std::pair<std::string, std::string> const parseFieldNamePair(std::string const& opt, std::string const& val) {
    std::pair<std::string, std::string> p;
    size_t i = val.find_first_of(',');
    if (i == std::string::npos) {
        throw std::runtime_error("--" + opt + "=" + val + " is not a comma separated field name pair.");
    }
    if (val.find_first_of(',', i + 1) != std::string::npos) {
        throw std::runtime_error("--" + opt + "=" + val + " is not a comma separated field name pair.");
    }
    p.first = trim(val.substr(0, i));
    p.second = trim(val.substr(i + 1));
    if (p.first.empty() || p.second.empty()) {
        throw std::runtime_error("--" + opt + "=" + val + " is not a comma separated field name pair.");
    }
    return p;
}

void defineInputOptions(po::options_description& opts) {
    po::options_description input("\\______________________ Input", 80);
    input.add_options()("in.path,i", po::value<std::vector<std::string>>(),
                        "An input file or directory name. If the name identifies a "
                        "directory, then all the files and symbolic links to files in "
                        "the directory are treated as inputs. This option must be "
                        "specified at least once.");
    input.add_options()("in.is-parquet", po::bool_switch()->default_value(false),
                        "If true, input files are assumed to be parquet files.");
    input.add_options()("in.parq2csv-quote", po::bool_switch()->default_value(false),
                        "If true then put double quotes around valid fields when translating "
                        "the parquet files to CSV. This option is only valid when --in.is-parquet "
                        "is specified. Note this flag requires --out.csv.no-quote=false.");
    input.add_options()("in.parq2csv-any-bool-default", po::value<int>(),
                        "The option specifies the default value for undefined (null) boolean "
                        "fields when translating parquet files to CSV. 0 will be interpreted "
                        " as false, any other value will be interpreted as true. If the option is "
                        " not specified then SQL NULL value will be injected into the CSV output.");
    opts.add(input);
}

InputLines const makeInputLines(ConfigStore const& config) {
    size_t const blockSize = config.get<size_t>("mr.block-size");
    if (blockSize < 1 || blockSize > 1024) {
        throw std::runtime_error(
                "The IO block size given by --mr.block-size "
                "must be between 1 and 1024 MiB.");
    }
    if (!config.has("in.path")) {
        throw std::runtime_error(
                "At least one input file must be provided "
                "using --in.path.");
    }
    std::vector<fs::path> paths;
    for (auto&& s : config.get<std::vector<std::string>>("in.path")) {
        fs::path p(s);
        fs::file_status stat = fs::status(p);
        if (stat.type() == fs::regular_file && fs::file_size(p) > 0) {
            paths.push_back(p);
        } else if (stat.type() == fs::directory_file) {
            for (auto const& entry : fs::directory_iterator(p)) {
                if (entry.status().type() == fs::regular_file && fs::file_size(entry.path()) > 0) {
                    paths.push_back(entry.path());
                }
            }
        }
    }
    if (paths.empty()) {
        throw std::runtime_error(
                "No non-empty input files found among the "
                "files and directories specified via --in.path.");
    }
    if (!config.flag("in.is-parquet")) return InputLines(paths, blockSize * MiB, false);

    // In case input files are parquet files, data from config file have to be transfered to the parquet
    // reading class Arrow : collect parameter name list to be read from parquet file
    ConfigParamArrow configParamArrow;
    if (config.has("in.csv.field")) {
        configParamArrow.columns = config.get<std::vector<std::string>>("in.csv.field");
    }
    if (config.has("in.csv.optional")) {
        for (auto const& column : config.get<std::vector<std::string>>("in.csv.optional")) {
            configParamArrow.optionalColumns.insert(column);
        }
    }
    configParamArrow.str_null =
            config.has("in.csv.null") ? config.get<std::string>("in.csv.null") : std::string();
    configParamArrow.str_delimiter =
            config.has("in.csv.delimiter") ? config.get<std::string>("in.csv.delimiter") : std::string();
    configParamArrow.str_escape =
            config.has("in.csv.escape") ? config.get<std::string>("in.csv.escape") : std::string();
    configParamArrow.quote = config.flag("in.parq2csv-quote");
    bool const out_no_quote = config.has("out.csv.no-quote") ? config.get<bool>("out.csv.no-quote") : false;
    if (configParamArrow.quote && out_no_quote) {
        throw std::runtime_error("Option --in.parq2csv-quote=true requires --out.csv.no-quote=false");
    }
    configParamArrow.anyBoolDefault = ConfigParamArrow::ANY_BOOL_DEFAULT::SET_NULL;
    if (config.has("in.parq2csv-any-bool-default")) {
        int const val = config.get<int>("in.parq2csv-any-bool-default");
        configParamArrow.anyBoolDefault = val == 0 ? ConfigParamArrow::ANY_BOOL_DEFAULT::SET_FALSE
                                                   : ConfigParamArrow::ANY_BOOL_DEFAULT::SET_TRUE;
    }

    // Direct parquet file reading is not possible using MT - March 2023
    if (config.has("mr.num-workers") && config.get<int>("mr.num-workers") > 1)
        throw std::runtime_error(
                "Parquet file partition cannot be done in MT - mr.num-workers parameter must be set to 1 in "
                "partition.json file ");

    return InputLines(paths, blockSize * MiB, false, configParamArrow);
}

void defineOutputOptions(po::options_description& opts) {
    po::options_description output("\\_____________________ Output", 80);
    output.add_options()("out.dir", po::value<std::string>(), "The directory to write output files to.");
    output.add_options()("out.num-nodes", po::value<uint32_t>()->default_value(1u),
                         "The number of down-stream nodes that will be using the output "
                         "files. If this is more than 1, then output files are assigned to "
                         "nodes by hashing and are placed into a sub-directory of out.dir "
                         "named node_XXXXX, where XXXXX is a logical node ID between 0 and "
                         "out.num-nodes - 1.");
    opts.add(output);
}

void makeOutputDirectory(ConfigStore& config, bool mayExist) {
    fs::path outDir;
    if (config.has("out.dir")) {
        outDir = config.get<std::string>("out.dir");
    }
    if (outDir.empty()) {
        throw std::invalid_argument("No output directory specified (use --out.dir).");
    }
    outDir = fs::system_complete(outDir);
    if (outDir.filename() == ".") {
        // fs::create_directories returns false for "does_not_exist/", even
        // when "does_not_exist" must be created. This is because the
        // trailing slash causes the last path component to be ".", which
        // exists once it is iterated to.
        outDir.remove_filename();
    }
    config.set("out.dir", outDir.string());
    if (fs::create_directories(outDir) == false && !mayExist) {
        throw std::runtime_error("The output directory --out.dir=" + outDir.string() +
                                 " already exists - please choose another.");
    }
}

void ensureOutputFieldExists(ConfigStore& config, std::string const& opt) {
    if (!config.has(opt)) {
        return;
    }
    std::vector<std::string> columns;
    if (!config.has("out.csv.field")) {
        if (!config.has("in.csv.field")) {
            throw std::invalid_argument("Input CSV column names not specified.");
        }
        columns = config.get<std::vector<std::string>>("in.csv.field");
    } else {
        columns = config.get<std::vector<std::string>>("out.csv.field");
    }
    std::string const column = config.get<std::string>(opt);
    if (std::find(columns.begin(), columns.end(), column) == columns.end()) {
        columns.push_back(column);
    }
    config.set("out.csv.field", columns);
}

std::vector<int32_t> const chunksToDuplicate(Chunker const& chunker, ConfigStore const& config) {
    if (config.has("chunk-id")) {
        return config.get<std::vector<int32_t>>("chunk-id");
    }
    SphericalBox region(config.get<double>("lon-min"), config.get<double>("lon-max"),
                        config.get<double>("lat-min"), config.get<double>("lat-max"));
    uint32_t node = 0;
    uint32_t numNodes = 1;
    if (config.has("out.node")) {
        node = config.get<uint32_t>("out.node");
        numNodes = config.get<uint32_t>("out.num-nodes");
        if (node >= numNodes) {
            std::runtime_error(
                    "The --out.node option value "
                    "must be less than --out.num-nodes.");
        }
    }
    return chunker.getChunksIn(region, node, numNodes);
}

}  // namespace lsst::partition
