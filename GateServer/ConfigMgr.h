#pragma once
#include "const.h"
#include <fstream>//文件流，用于读取配置文件
#include <boost/property_tree/ptree.hpp>
#include <boost/property_tree/ini_parser.hpp>
#include <boost/filesystem.hpp>
#include <map>
#include <iostream>

//代表INI文件中的一个节Section，包含多个key-value对
struct SectionInfo {
	SectionInfo() {}
	//析构函数：清空存储的key-value对
	~SectionInfo() { _section_datas.clear(); }

	//拷贝构造函数：支持结构体拷贝
	SectionInfo(const SectionInfo& src) {
		_section_datas = src._section_datas;
	}

	//赋值运算符重载：防止浅拷贝导致资源冲突
	SectionInfo& operator = (const SectionInfo& src) {
		if (&src == this) {
			return *this;
		}

		this->_section_datas = src._section_datas;
		return *this;
	}

	//存储key-value对的map，key和value都是字符串
	std::map<std::string, std::string> _section_datas;
	//重载[]运算符：通过key获取对应的value，如果key不存在则返回一个空格字符串
	std::string operator[](const std::string& key) {
		//如果key不存在，返回一个空格字符串，避免访问不存在的key导致程序崩溃
		if (_section_datas.find(key) == _section_datas.end()) {
			return " ";
		}
		//如果key存在，返回对应的value
		return _section_datas[key];
	}
};

class ConfigMgr
{
public:
	//析构函数：清空存储的节Section信息
	~ConfigMgr() {
		_config_map.clear();
	}

	// 【关键】重载 [] 运算符
	// 作用：通过 节名(section) 获取 SectionInfo 对象
	// 配合上面的重载，实现链式调用：["节名"]["键名"]
	SectionInfo operator[](const std::string& section) {
		if (_config_map.find(section) == _config_map.end()) {
			return SectionInfo();
		}

		return _config_map[section];
	}

	//单例模式获取实例，静态局部变量保证线程安全和全局唯一
	static ConfigMgr& Inst() {
		static ConfigMgr cfg_mgr;
		return cfg_mgr;
	}

	//拷贝构造函数：支持ConfigMgr对象的拷贝
	ConfigMgr(const ConfigMgr& src) {
		_config_map = src._config_map;
	}

	//赋值运算符重载：防止浅拷贝导致资源冲突
	ConfigMgr& operator=(const ConfigMgr& src) {
		if (&src == this) {
			return *this;
		}

		_config_map = src._config_map;
	}

private:
	//私有构造函数：外部无法直接创建ConfigMgr对象，只能通过单例Inst()方法获取实例
	ConfigMgr();
	//核心存储：key=节Section名称，value=对应的SectionInfo对象（包含该节下的所有key-value对）
	std::map<std::string, SectionInfo> _config_map;
	
};

