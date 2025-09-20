#pragma once
#include "../common/net.hpp"
#include <unordered_set>
namespace tewrpc
{
    namespace server
    {
        // 主题发布与订阅管理(服务端主要是对发布的主题与订阅者进行管理)
        class PSManager
        {
        public:
            using ptr = std::shared_ptr<PSManager>;
            // PSManager(){};
            //  向外提供两个接口
            //  1.针对主题操作请求的处理回调函数，注册在dispatcher中
            void OnTopicRequest(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                auto optype = msg->GetOptype();
                bool ret = true;
                switch (optype)
                {
                    // 主题的创建
                case TOPIC_OPTYPE::TOPIC_CREATE:
                    AddTopic(conn, msg);
                    break;
                    // 主题的删除
                case TOPIC_OPTYPE::TOPIC_DELETE:
                    RemoveTopic(conn, msg);
                    break;
                    // 主题的订阅
                case TOPIC_OPTYPE::TOPIC_SUBSCRIBE:
                    ret = SubScribleTopic(conn, msg);
                    break;
                    // 取消订阅主题
                case TOPIC_OPTYPE::TOPIC_CANCEL:
                    CancelSubTopic(conn, msg);
                    break;
                    // 主题发布
                case TOPIC_OPTYPE::TOPIC_PUBISH:
                    ret = TopicPublish(conn, msg);
                    break;
                default: // err_optype
                    return ErrnoResponse(conn, msg, RCODE::RCODE_INVALID_TOPIC_OPTYPE);
                }
                if (ret)
                {
                    return Topic_Response(conn, msg);
                }
                return ErrnoResponse(conn, msg, RCODE::RCODE_NOT_EXIST_TOPIC);
            }
            // 2.针对连接断开的回调函数，主要是需要对订阅者连接进行操作
            void ShutDown(const BaseConnection::ptr &conn)
            {
                // 如果断开是订阅者，则需要将该订阅者的映射关系移除
                // 且需要修正受影响的所有主题对象(订阅者要减少一个,在外部操作)
                // 所以首先判断是订阅者连接还是发布者连接
                Subscrible::ptr subscrible;
                std::vector<Topic::ptr> topics; // 用来获取所有受影响的主题对象
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto sub_it = _subcribles.find(conn);
                    if (sub_it == _subcribles.end())
                    {
                        // 不是订阅者直接返回
                        return;
                    }
                    // 走到这里就是订阅者连接
                    subscrible = sub_it->second;
                    // 获取所有受影响的主题对象
                    for (auto &topic_name : subscrible->topics)
                    {
                        auto topic_it = _topics.find(topic_name);
                        if (topic_it == _topics.end())
                            continue;
                        topics.push_back(topic_it->second);
                    }
                    // 找到所有受影响的主题对象后，就将该订阅者的映射关系删除
                    _subcribles.erase(sub_it);
                }
                // 移除每一个受影响的主题中的该订阅者
                for (auto &topic : topics)
                {
                    topic->RemoveSubscrible(subscrible);
                }
            }

        private:
            // 针对不同请求做出的响应，主要有两种：
            // 错误响应：一种是主题对象找不到的错误，一个是非法操作错误
            // 正确响应：直接返回响应状态码即可
            void ErrnoResponse(const BaseConnection::ptr &con, const TopicRequest::ptr &msg, RCODE rocde)
            {
                auto rsp = MessageFactory::create<TopicResponse>();
                rsp->SetId(msg->Id());
                rsp->SetType(MTYPE::RSP_TOPIC);
                rsp->SetRcode(rocde);
                // 构造完毕就可以将响应通过连接发送给客户端
                con->Send(rsp);
            }
            void Topic_Response(const BaseConnection::ptr &con, const TopicRequest::ptr &msg)
            {
                // 首先构造一个服务响应对象,对于服务注册的响应，它不需要使用方法名称与主机地址字段
                auto rsp = MessageFactory::create<TopicResponse>();
                rsp->SetId(msg->Id());
                rsp->SetType(MTYPE::RSP_TOPIC);
                rsp->SetRcode(RCODE::RCODE_OK);
                // 构造完毕就可以将响应通过连接发送给客户端
                con->Send(rsp);
            }

        private:
            // 当请求是一个创建主题操作,服务端如何处理？
            void AddTopic(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                // 就是根据主题名称构建一个主题对象，然后设置映射关系
                auto topic_name = msg->GetTopicKey();
                std::unique_lock<std::mutex> lock(_mutex);
                Topic::ptr topic = std::make_shared<Topic>(topic_name);
                _topics.insert(std::make_pair(topic_name, topic));
            }
            // 当请求是一个删除主题操作,服务端如何处理？
            void RemoveTopic(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                // 删除主题，不仅仅要将主题的映射关系删除掉，还要将受影响的订阅者中的主题删除掉
                // 1.第一步是先找到所有受影响的订阅者，然后移除它们的主题（放在外部处理）
                // 2.删除主题的映射关系
                std::unordered_set<Subscrible::ptr> subscribles;
                auto topic_name = msg->GetTopicKey();
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _topics.find(topic_name);
                    if (it == _topics.end())
                    {
                        // 没有找到主题，就直接返回
                        return;
                    }
                    // 找到主题对象，那么就能找到订阅该主题的所有订阅者
                    subscribles = it->second->subscribles;
                    // 然后将主题的映射关系删除
                    _topics.erase(it);
                }
                // 在外部让所有的订阅者删除指定主题，因为内部自己有锁
                for (auto &subscrible : subscribles)
                {
                    subscrible->RemoveTopic(topic_name);
                }
            }
            // 当请求是一个订阅主题操作,服务端如何处理？
            bool SubScribleTopic(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                // 订阅者订阅一个主题，则该主题对象中要多出一个订阅者。该订阅者要多出一个订阅主题。
                // 要注意订阅者如果是第一次订阅，那么是找不到连接与订阅者的映射关系的，这个是没错的
                // 这个时候需要构建连接与订阅者的映射关系，并且给订阅者的订阅主题增加一个(要在外部操作)
                auto topic_name = msg->GetTopicKey();
                Subscrible::ptr subscrible;
                Topic::ptr topic;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    // 首先根据主题名称找到主题对象
                    auto topic_it = _topics.find(topic_name);
                    if (topic_it == _topics.end())
                    {
                        // 没有找到主题对象，是不对的
                        return false;
                    }
                    topic = topic_it->second;
                    // 根据连接找到对应的订阅者，如果没有就构建一个对象并插入
                    auto sub_it = _subcribles.find(conn);
                    if (sub_it == _subcribles.end())
                    {
                        // 没有找到就需要构建一个，并设置映射关系
                        subscrible = std::make_shared<Subscrible>(conn);
                        _subcribles.insert(std::make_pair(conn, subscrible));
                    }
                    else
                    {
                        // 如果找到则直接返回
                        subscrible = sub_it->second;
                    }
                }
                // 在外部对主题对象，订阅者对象进行操作，因为它们自己内部有锁保护
                topic->AppendSubscrible(subscrible);
                subscrible->AppendTopic(topic_name);
                return true;
            }

            // 当请求是一个取消订阅主题操作,服务端如何处理？
            void CancelSubTopic(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                // 当找不到主题就说明你这个订阅者没有订阅这个主题，也不用删除对应的关系，直接返回即可
                auto topic_name = msg->GetTopicKey();
                Subscrible::ptr subscrible;
                Topic::ptr topic;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    // 首先根据主题名称找到主题对象
                    auto topic_it = _topics.find(topic_name);
                    if (topic_it != _topics.end())
                    {
                        // 找到主题对象了
                        topic = topic_it->second;
                    }
                    // 根据连接找到对应的订阅者
                    auto sub_it = _subcribles.find(conn);
                    if (sub_it != _subcribles.end())
                    {
                        // 找到订阅者对象
                        subscrible = sub_it->second;
                    }
                }
                // 在外部对主题对象，订阅者对象进行操作，因为它们自己内部有锁保护
                if (topic && subscrible)
                    topic->RemoveSubscrible(subscrible);
                if (subscrible)
                    subscrible->RemoveTopic(topic_name);
            }
            // 当请求是一个主题发布操作,服务端如何处理？
            bool TopicPublish(const BaseConnection::ptr &conn, const TopicRequest::ptr &msg)
            {
                // 发布的消息就在msg中，所有要将这个msg转发给所有订阅该主题的订阅者
                // 所以先根据主题名称找到主题对象
                auto topic_name = msg->GetTopicKey();
                Topic::ptr topic;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto topic_it = _topics.find(topic_name);
                    if (topic_it == _topics.end())
                    {
                        // 没有找到主题对象，则发布会失败
                        return false;
                    }
                    // 找到主题对象
                    topic = topic_it->second;
                }
                // 将消息发布给所有订阅该主题的订阅者
                topic->Publish(msg);
                return true;
            }

        private:
            // 订阅者对象
            struct Subscrible
            {
                using ptr = std::shared_ptr<Subscrible>;
                std::mutex mutex;
                BaseConnection::ptr conn;               // 订阅者服务端对应的连接
                std::unordered_set<std::string> topics; // 订阅者订阅的所有主题
                // 根据连接构造对应的订阅者对象
                Subscrible(const BaseConnection::ptr &conn) : conn(conn) {}
                // 当订阅者订阅了一个主题时调用,因为订阅者会多出一个订阅主题
                void AppendTopic(const std::string &name)
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    topics.insert(name);
                }
                // 移除订阅者中指定的主题(当取消订阅主题或者删除主题时调用)
                // 当删除主题时，需要将主题对象中所有订阅者的订阅的主题移除一个
                void RemoveTopic(const std::string &name)
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    topics.erase(name);
                }
            };
            // 主题对象
            struct Topic
            {
                // 根据主题名称构建一个主题对象
                Topic(const std::string topic_name) : topic_name(topic_name) {};
                using ptr = std::shared_ptr<Topic>;
                std::mutex mutex;
                std::string topic_name;                          // 主题的名称
                std::unordered_set<Subscrible::ptr> subscribles; // 订阅主题的所有订阅者
                // 当订阅者订阅该主题时调用，因为该主题就会新增一个订阅者
                void AppendSubscrible(const Subscrible::ptr &subscrible)
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    subscribles.insert(subscrible);
                }
                // 当取消订阅该主题时调用，那么该主题就会少一个订阅者
                void RemoveSubscrible(const Subscrible::ptr &subscrible)
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    subscribles.erase(subscrible);
                }
                // 当该主题发布消息时调用，将请求转发给所有订阅者
                void Publish(const BaseMessage::ptr &msg)
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    for (auto &subscrible : subscribles)
                    {
                        subscrible->conn->Send(msg);
                    }
                }
            };
            // 服务端对主题和订阅者进行数据管理
        private:
            std::mutex _mutex;
            // 主题名称与主题对象之间的映射(也就是主题与订阅该主题的所有订阅者映射关系)
            std::unordered_map<std::string, Topic::ptr> _topics;
            // 连接与订阅者之间的映射
            std::unordered_map<BaseConnection::ptr, Subscrible::ptr> _subcribles;
        };
    }
}