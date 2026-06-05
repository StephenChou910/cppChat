#include "ConfigMgr.h"

ConfigMgr::ConfigMgr()
{
	// 获取当前程序的工作目录
	boost::filesystem::path current_path = boost::filesystem::current_path();
	// 拼接配置文件路径，假设配置文件名为 config.ini，位于当前工作目录下
	boost::filesystem::path config_path = current_path / "config.ini";
	std::cout << "Config path: " << config_path << std::endl;

	//ptree是bosst的属性树，用于存储配置文件中的层次结构数据，read_ini函数将INI文件解析到ptree中
	boost::property_tree::ptree pt;
	// 解析INI文件，读取配置数据到ptree中
	boost::property_tree::read_ini(config_path.string(), pt);

	// 遍历ptree中的每个节(section)，将节名和对应的key-value对存储到_config_map中
	for (const auto& section_pair : pt) {
		//拿到节的名字：GateServer、VarifyServer、Mysql、Redis...
		const ::std::string& section_name = section_pair.first;
		// 拿到这个节下面的所有内容
		const boost::property_tree::ptree& section_tree = section_pair.second;

		// 定义一个临时map，存当前节的 key=value
		std::map<std::string, std::string> section_config;
		for (const auto& key_value_pair : section_tree) {
			const std::string& key = key_value_pair.first;
			const std::string& value = key_value_pair.second.get_value<std::string>();
			section_config[key] = value;
		}
		SectionInfo sectionInfo;
		sectionInfo._section_datas = section_config;
		//把当前节的配置信息存储到全局配置map中，key是节名，value是SectionInfo对象
		_config_map[section_name] = sectionInfo;
	}

	//遍历当前节的所有key-value对，打印出来验证是否正确读取了配置文件
	for (const auto& section_entry : _config_map) {
		const std::string& section_name = section_entry.first;
		SectionInfo section_config = section_entry.second;
		std::cout << "[" << section_name << "]" << std::endl;
		for (const auto& key_value_pair : section_config._section_datas) {
			std::cout << key_value_pair.first << "=" << key_value_pair.second << std::endl;
		}
	}

}
