#include<stdio.h>
#include<unistd.h>
#include<sys/epoll.h>
#include<sys/socket.h>
#include<arpa/inet.h>
#include<netinet/in.h>
#include<string.h>
#include<errno.h>
#include<fcntl.h>
#include<stdlib.h>
#include<signal.h>
#include<stdint.h>
#include "log.h"
#include<netinet/tcp.h>
#include<time.h>
#include<signal.h>
#include<sys/signalfd.h>
/*
协议定义：

数据包的类型有所不同，但所有数据包都使用固定的统一格式:
[数据头][数据类型][数据体]

[数据头]数据头Header，uint32_t的4字节32位二进制，用来表示数据体的长度，所以又称“数据体长度”
[数据类型]数据类型Type，uint8_t的1字节8位二进制，用来表示数据体的类型
[数据体]数据体是有效数据，他根据不同的type有不同的结构，需要做不同的操作

简单来说数据头是讲数据体有多长的，数据类型是讲数据是哪一类的、用来干什么的，数据体就是要被拿来使用的数据本身
但数据体实际上内部结构也有所不同，需要根据不同的类型进行其他的操作，可能还需要进一步解析等等

几种不同的Type对应的数据体结构：

	MSG_CHAT:
		服务器接收的MSG_CHAT类型[数据体]:
		[文本消息]
		服务器发送的MSG_CHAT类型[数据体]:
		[用户名长度][用户名][文本消息]
		[用户名长度]和[用户名]在客户端初始链接时通过一系列操作建立后保存在服务器内，发送时通过服务器内部代码加工进发送的数据包
	
	MSG_NOTICE:
		MSG_NOTICE类型是服务器专用回信类型，专门用来给客户端发送提示用的
		MSG_NOTICE的[数据体]:
		[文本消息]
	
	MSG_REGIS:
		MSG_REGIS类型是新客户端用于登录时的类型，同时被服务器与客户端使用
		MSG_REGIS类型的[数据体]:
		[文本消息]

	MSG_RECOGISE:
		用于回应客户端确认其完成登录，进入可用状态
		MSG_RECOGISE类型的[数据体];
		[文本消息]
*/

#define MAX_EVENTS 128						//最大同时处理响应链接数
#define MAX_CLIENTS 1024					//最大客户端链接数
#define MAX_PACKET 1024						//单个数据包最大大小
#define RCBUF_SIZE (2 * MAX_PACKET + 4 )	//接收缓冲区长度
#define SDBUF_SIZE (4 * MAX_PACKET + 4 )	//发送缓冲区长度
#define MAX_NAME 32							//最长名字

#define MSG_REGIS 0		//注册消息
#define MSG_LOGIN 1		//登录消息
#define MSG_LOGOUT 2	//登出消息
#define MSG_CHAT 3		//聊天消息
#define MSG_NOTICE 4	//服务器提示
#define MSG_RECOGISE 5	//登录认可消息
#define MSG_TEST 6		//转变测试机申请

int epfd;

#define STA_ERROR -1		//已经发生致命错误的连接，错误有系统级错误和业务违规两种
#define STA_DISCONNECT 0	//该连接为空连接
#define STA_UNREADY 1		//未完成注册，不可直接使用
#define STA_READY 2			//已完成注册，可以正常使用
#define STA_TEST 3			//测试发报机，不对其进行广播
#define STA_ILEGAL 4		//协议层错误的连接，如非法大包


double accept_num = 0;				//accept的总连接数
double conns_full_close_num = 0;		//因为conns名单满了而拒接的总连接数
double ready_connect_num = 0;		//完成了注册的连接数
double error_disconnect_num = 0;		//致命失败连接数
double ilegal_disconnect_num = 0;	//违法导致断开的连接数
double normal_disconnect_num = 0;	//正常断开的连接数

//平行关系，互不包含
double empty_packet_num = 0;			//空数据包个数
double oversize_packet_num = 0;		//超载包个数
double legal_packet_num = 0;			//合法包个数，这些数据包进入dispatch
double unknow_type_packet_num = 0;	//未知类型数据包

//属于legal_packet_num的具体分支情况
double regis_packet_num = 0;			//regis包个数
double chat_packet_num = 0;			//chat包个数
double infraction_packet_num = 0;	//违规包个数（请求不符合权限，如STA_UNREADY连接发送MSG_CHAT类型数据包）。注意，违规包同时也是regis/chat类型数据包，他们是重叠身份

double extra_flush_num = 0;			//在msg_cpy内而外进行flush的次数
double msg_cpy_drop_num = 0;			//因为sdbuf积满而无法完整填充数据包而丢包的个数
double msg_cpy_success_num = 0;		//正常完成sdbuf数据包填充的个数

long double work_time = 0;					//服务器从收到第一轮任意请求开始，到最后一轮events事件处理完成后的用时，这依赖signalfd在一切其他工作完成后再触发，否则会丢失最后一轮events事件处理的时间
long double epoll_wait_time = 0;			//服务器在work_time期间，无事件响应而等待的事件，包括了epoll_wait获取事件列表的事件，在第一次有事件之后才开始统计，从开机到第一次有事件这之间的时间是不记录的
long double accept_client_time = 0;			//进行accept接受客户端并初始化的时间
long double epollin_time = 0;				//处理EPOLLIN事件的总时间
long double flush_all_time = 0;				//events轮末进行flush_all的总时间，不包括最后的signalfd里的单次flush_all用时
long double fail_list_process_time = 0;		//延迟关闭机制进行的时间

//epollin内分类
long double recv_time = 0;					//使用recv_clear录入数据的总时间
long double packet_using_time = 0;			//数据包在服务器内部被使用的时间，不包括删除所用的时间，即dispatch的总时间

//packet_using_time的分支
long double regis_packet_time = 0;			//处理regis数据包的时间（不包含最后数据包使用完后删除所用的时间）
long double chat_packet_time = 0;			//处理chat数据包的时间（不包含最后数据包使用完后删除所用的时间）

//chat_packet_time分支
long double msg_cpy_time = 0;				//进行群播复制的用时



//结构体设计rclen和sdlen是显式设计，因为不太好给二进制数据包设定哨兵，这种做法能使得更安全，代码编写更方便
typedef struct Conn {
	int fd;
	//接收缓冲区
	char rcbuf[RCBUF_SIZE];
	//接收缓冲区的数据字节长度
	int rclen;
	//发送缓冲区
	char sdbuf[SDBUF_SIZE];
	//发送缓冲区的长度
	int sdlen;
	//客户端用名
	char name[MAX_NAME];
	//名字长度
	uint32_t name_len;
	//连接状态
	int status;		//-1故障  0未启用  1已连接	2已可完成登录，可启用
}Conn;

//已连接客户端
Conn conns[MAX_CLIENTS];

//失效列表
//失效链接处理机制：
//无论是什么链接失效了，都要放进这个列表里，等待事件响应轮结束后统一管理
//链接失效分两种情况：1.链接正常断开   2.链接异常
//在处理失效链接列表时会根据对应链接的情况进行不同的报告，但处理目前还是相同的
Conn* fail_list[MAX_CLIENTS];

int notice(Conn* conn, uint8_t type, const char* buf, int len);
int packet_dispatch(Conn* conn);
int flush(Conn* conn);

//微秒级时间戳
uint64_t current_us() {
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000 + (uint64_t)ts.tv_nsec / 1000;
}

//非阻塞IO设置
void set_nonblock(int fd) {
	int flag = fcntl(fd, F_GETFL, 0);
	fcntl(fd, F_SETFL, flag | O_NONBLOCK);
}

//先在整个conns名单遍历一遍，找到空位后将这个连接初始化，再放入，这个放入的位置idx几乎是随机，只是按顺序找空位，他所处的位置不再代表任何含义
Conn* conn_insert(int fd) {
	for (int i = 0; i < MAX_CLIENTS; i++) {
		if (conns[i].fd == -1) {
			conns[i].fd = fd;
			conns[i].rclen = 0;
			conns[i].sdlen = 0;
			memcpy(conns[i].name, "unknown", 7);
			conns[i].name_len = 7;
			conns[i].status = STA_UNREADY;
			return &conns[i];
		}
	}
	return NULL;
}



//失效链接入队
void report(Conn* conn) {
	for (int i = 0; i < MAX_CLIENTS; i++) {
		//检查这个位置是否有空，如果非空的话就检查是否是conn
		if (fail_list[i] != NULL) {
			if (fail_list[i]->fd == conn->fd)break;
		}
		//该链接是否为空位
		if (fail_list[i] == NULL){
			fail_list[i] = conn;
			LOG(LOG_DEBUG, conn->fd, "Client:%.*s has been push into fail_list", conn->name_len, conn->name);
			break;
		}
	}
}

//关闭该从本机到对端的TCP Nagle算法
void set_nodelay(Conn* conn) {
	int fd = conn->fd;
	int one = 1;
	if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) < 0) {
		perror("setsockopt TCP_NODELAY");
		LOG(LOG_INFO, fd, "setsockopt TCP_NODELAY");
		conn->status = STA_ERROR;
		report(conn);
	}
}

//清理
void clean(Conn* conn) {
	if (conn->fd == -1) {
		LOG(LOG_INFO, conn->fd, "Can't close fd:-1");
		return;
	}

	if (conn->status == STA_ERROR)error_disconnect_num++;
	else if (conn->status == STA_ILEGAL)ilegal_disconnect_num++;
	else normal_disconnect_num++;

	//先除名，再关闭，防止fd被复用但又被除名
	LOG(LOG_INFO, conn->fd, "Client:%.*s disconnect,status %d -> STA_DISCONNECT", conn->name_len, conn->name,conn->status);

	epoll_ctl(epfd, EPOLL_CTL_DEL, conn->fd, NULL);
	int fd = conn->fd;
	conn->fd = -1;
	conn->rclen = 0;
	conn->sdlen = 0;
	conn->status = STA_DISCONNECT;
	memcpy(conn->name, "unknown", 7);
	conn->name_len = 7;
	close(fd);
}
//返回值为-1的情况代表错误和客户端关闭，这两种都需要进行处理，所以被归为一类
//正常情况返回值为got
//recv_clear只负责一件事，就是尽可能把rcbuf写满，至于内核缓冲区是否排空，无所谓，内核缓冲区有残留的话下次epoll_wait会再次触发
//连接正常读取：返回值>=0
//连接关闭：返回值=-2
//连接出现致命错误：返回值=-1
int recv_clear(Conn* conn) {
	int got = 0;
	while (1) {
		int space = RCBUF_SIZE - conn->rclen;
		//写满了，就到这吧
		if (space == 0) {
			return got;
		}
		int n = recv(conn->fd, conn->rcbuf + conn->rclen, space, 0);
		if (n == 0) { 
			//当客户端发完消息并直接关闭时，客户端发送的FIN可能会紧跟在上一条消息的后面
			//而我们在while循环读取，读取完最后一条消息时got能正常获取消息，
			//但在收到FIN后TCP状态就已经变成EOF
			//下一轮循环会读取到n==0，直接触发return -2，关闭连接，而最后一条消息还没消费
			//在这里加一层判断，如果还有消息没处理，socket的EOF状态我们读取到了但暂不处理，虽然我们前面recv了n==0，但关闭是一种状态，不会因为前面读取了n==0，状态就消失
			//而这个EOF状态会继续触发epoll_wait，在下一轮epoll被我们收到，这依赖LT模式
			if (got > 0)return got;
			return -2; 
		}
		else if (n < 0) {
			//内核缓冲区排空
			if (errno == EAGAIN||errno == EWOULDBLOCK ) {
				//正常情况下到这里是缓冲区发完了，返回前面已经发送的数据量
				//但是有可能一开始内核缓冲区就是空的，这里got为0
				return got;
			}
			else if (errno == EINTR) {
				//系统打断，重试
				continue;
			}
			else {
				//错误处理
				perror("recv");
				return -1;
			}
		}
		else if (n > 0) {
			conn->rclen += n;
			got += n;
		}
	}
}

//将一条数据完整的搬进conn，并进行指针偏移
//如果成功，就返回1，产生失败返回-1，无法完成任务返回-2
int msg_cpy(char*buf, int length, Conn* conn) {
	//如果连接的用户态缓冲区不足，就先尝试一次flush，如果flush后还是没办法拷贝，就直接放弃这个包,执行静默丢包
	//不可以说能塞多少塞多少，这会导致没塞下的包被丢失后，客户端协议永远没办法解析完整这个包，实际上导致解析错乱，把别的数据包的消息头拿去解析了
	if (SDBUF_SIZE - conn->sdlen < length) {
		int r = flush(conn);
		if (r == -1) {
			extra_flush_num++;
			return -1;
		}
		if (SDBUF_SIZE - conn->sdlen < length) {
			LOG(LOG_WARN, conn->fd, "Client:%.*s space no enough,drop packet", conn->name_len, conn->name);
			return -2;
		}
	}
	memcpy(conn->sdbuf + conn->sdlen, buf, length);
	conn->sdlen += length;

	return 1;
}

//发送：三种结果，内核缓冲区满send终止，sdbuf完全发送，或者两种同时发生
//三种返回值代表三种情况
//1.返回0，代表发送的数据为0
//2.返回>0，代表有数据正常发送，但不一定是将sdbuf里所有东西都发送了，不代表发送了一个完整的数据包
//  这种情况要么就是发送缓冲区已满，要么就是sdbuf被清空了
//3.返回-1，代表出错
int send_clear(Conn* conn) {
	//fd==-1其实应该由上一层判断，这里为防御性设计
	if (conn->fd == -1)return 0;
	if (conn->sdlen == 0)return 0;
	int sent = 0;
	while (conn->sdlen > sent) {
		int n = send(conn->fd, conn->sdbuf+sent, conn->sdlen-sent, MSG_NOSIGNAL);
		if (n < 0) {
			//内核缓冲区满了，已经尽力发送
			//内核缓冲区在可能第一次调用send之前就满了，导致send_clear直接触发EAGAIN直接返回为0的sent
			if (errno == EAGAIN||errno==EWOULDBLOCK) {
				conn->sdlen -= sent;
				//发送后不仅要调整sdlen指针，还要消除数据
				memmove(conn->sdbuf, conn->sdbuf + sent, conn->sdlen);
				return sent;
			}
			//系统打断应该继续尝试
			else if (errno == EINTR) {
				continue;
			}
			else {
				//其他情况
				//此处并不应该clean，应该交给上级
				//消费掉出错之前发送的数据，虽然没什么必要，因为一出错，就挂断，数据已经没有再次使用的可能性了
				conn->sdlen -= sent;
				memmove(conn->sdbuf, conn->sdbuf + sent, conn->sdlen);
				return -1;
			}
		}
		//在send里并不代表客户端关闭
		else if (n == 0) {
			return -1;
		}

		sent += n;
	}
	//触发conn->sdlen == sent，即所有的数据都被发出，此时内核缓冲区可能没满（循环直接结束了，没再次调用send就不知道什么情况）
	//这里无须调整sdbuf，指针自0开始，新数据会覆盖旧数据
	conn->sdlen -= sent;
	return sent;
}

//返回值-1代表连接致命失败或连接不应该调用该功能
int flush(Conn* conn) {
	//返回-1代表这个链接已经关闭，不可再用，上级程序应该采取其他操作
	if (conn->fd == -1)return -1;
	if (conn->status == STA_ERROR || conn->status == STA_DISCONNECT)return -1;
	int sd = send_clear(conn);
	if (sd < 0) {
		perror("send");
		//返回-1代表这个链接已经关闭，不可再用，上级程序应该采取其他操作
		return -1;
	}
	struct epoll_event ev;
	ev.data.ptr = conn;

	//不能直接sd==0判断，sd只代表发送了多少数据，发送了0个数据并不代表没数据可发送
	//也可能代表内核缓冲区在第一次调用send之前就满了，导致send_clear直接触发EAGAIN直接返回0
	if (conn->sdlen == 0) {
		//缓冲区为空，恢复可接收状态，避免LT模式下epoll_wait一直返回该连接可用
		ev.events = EPOLLIN | EPOLLRDHUP;
	}
	else if(conn->sdlen>0){

		//sdbuf用户态缓冲区还有数据没办法发出去，就注册可发送状态
		ev.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP;
	}
	epoll_ctl(epfd, EPOLL_CTL_MOD, conn->fd, &ev);
	//返回1代表正常
	return 1;
}

//名单缓冲区清空，遍历全部conns名单的sdbuf是否有数据，如果有数据，就调用flush进行发送
void flush_all() {
	for (int i = 0; i < MAX_CLIENTS; i++) {
		//检查链接状态,槽位是否有链接，发送缓冲区是否有堆积数据
		if (conns[i].status != STA_ERROR && conns[i].status != STA_DISCONNECT && conns[i].fd != -1 && conns[i].sdlen != 0) {
			int n = flush(&conns[i]);
			if (n == -1) {
				conns[i].status = STA_ERROR;
				report(&conns[i]);
			}
		}
	}
}

//recv和send板块只负责尽可能从缓冲区拿出和放入数据，而拿出数据是不是一条数据包，发送的是不是一条数据包他们不处理

//handler是所有数据包的审查中心，他负责接管原数据包的全部问题
//先调用接收器执行连接的EPOLLIN响应请求，接受完数据就进入数据包审查
//审查阶段会对数据包进行解析，判断其是否为一个完整的数据包，数据包是否非法，是否为空包
//通过审查后，将数据包原封不动地交给packet_dispatch进行分拣，再由分拣将数据包交给各个功能模块
//在功能模块完成工作后，将处理结果上报回handler，除了handler之外，不允许任何来自客户端的数据包被擅自处理，而是统一归到handler处理
//注：部分由服务器构造的数据包会直发至客户端，不经过handler，这类数据包通常不需要通过消费来进行对内存空间的调整
void handler(Conn* conn) {
	//检查当前链接状态
	if (conn->status == STA_ERROR || conn->status == STA_DISCONNECT) {
		return;
	}

	uint64_t recv_start_time = current_us();
	int n = recv_clear(conn);
	recv_time += current_us() - recv_start_time;

	if (n == -1) {		//连接失败
		LOG(LOG_ERROR, conn->fd, "Client:%.*s connection error,status %d -> STA_ERROR", conn->name_len, conn->name, conn->status);
		conn->status = STA_ERROR;
		report(conn);
		return;
	}
	else if (n == -2) {		//连接关闭
		LOG(LOG_INFO, conn->fd, "Client:%.*s disconnect,status %d -> STA_DISCONNECT",conn->name_len, conn->name, conn->status);
		conn->status = STA_DISCONNECT;
		report(conn);
		return;
	}
	while(conn->rclen >= 5) {		//头与标签完整，再进入数据体判断

		uint32_t body_len;

		//将rcbuf里取出头4个字节放进body_len
		memcpy(&body_len, conn->rcbuf, 4);
		body_len = ntohl(body_len);

		//非法大包，直接关闭违规客户端
		if (body_len > MAX_PACKET - 5) {
			oversize_packet_num++;
			char* buf = "Your package is over size";
			//可不检测notice是否产生致命错误，因为最后都要关闭连接
			notice(conn, MSG_NOTICE, buf, strlen(buf));
			LOG(LOG_INFO, conn->fd, "Client:%.*s Invalid package, status %d -> STA_ERROR", conn->name_len, conn->name, conn->status);
			conn->status = STA_ILEGAL;
			report(conn);
			break;
		}

		//防止空包,空包直接清除这个数据包
		if (body_len == 0) {
			empty_packet_num++;
			conn->rclen -= 5;
			memmove(conn->rcbuf, conn->rcbuf + 5, conn->rclen);
			LOG(LOG_INFO, conn->fd, "Client:%.*s Empty packet", conn->name_len, conn->name);
			continue;
		}

		//判断数据体长度是否为数据头要求的长度，即判断数据包是否完整
		if (conn->rclen - 5 >= body_len) {
			

			uint8_t type;
			memcpy(&type, conn->rcbuf + 4, 1);

			if (type > MSG_TEST || type < MSG_REGIS) {
				unknow_type_packet_num++;
				LOG(LOG_WARN, conn->fd, "Client:%.*s Unknown packet type", conn->name_len, conn->name);
				report(conn);
				conn->status = STA_ILEGAL;
				//消费掉该数据包
				conn->rclen -= 5 + body_len;
				memmove(conn->rcbuf, conn->rcbuf + body_len + 5, conn->rclen);

				continue;
			}

			legal_packet_num++;

			uint64_t process_start_time = current_us();
			int X = packet_dispatch(conn);
			uint64_t tmp_current_us = current_us();
			packet_using_time += tmp_current_us - process_start_time;
			if (type == MSG_CHAT)chat_packet_time += tmp_current_us - process_start_time;
			else if (type == MSG_REGIS)regis_packet_time += tmp_current_us - process_start_time;

			//现将数据包执行结果分为两种，一种是正常运行，正常运行并不一定指数据包达到了他的目的，即使没办法达到目的也属于正常运行的结果，统一进入消费环节
			//一种是致命失败，致命失败是需要直接进入清理程序的
			if (X == -1) {
				//致命失败，直接关闭链接
				LOG(LOG_ERROR, conn->fd, "Client:%.*s fail,status %d -> STA_ERROR", conn->name_len, conn->name, conn->status);
				conn->status = STA_ERROR;
				report(conn);
				break;
			}
			else if (X == 1) {
				//正常运行，消费数据包
				conn->rclen -= 5 + body_len;
				memmove(conn->rcbuf, conn->rcbuf + body_len + 5, conn->rclen);
			}
		}

		//不完整数据包
		else if (conn->rclen - 5 < body_len) {
			break;
		}
	}
}

//数据包分拣中心，所有的数据在被确定为一个数据包后,链接conn会进入分拣中心，确认数据包类型，根据数据包类型进行不同操作
int packet_dispatch(Conn* conn) {
	//解析数据体长度
	uint32_t len;
	memcpy(&len, conn->rcbuf, sizeof(len));
	len = ntohl(len);
	//获取数据类型
	uint8_t type;
	memcpy(&type, conn->rcbuf + 4, 1);
	//分拣
	if (type == MSG_REGIS) {
		regis_packet_num++;
		if (conn->status != STA_UNREADY) {//状态不符合消息管制，拒收丢弃
			infraction_packet_num++;
			LOG(LOG_INFO, conn->fd, "Client:%.*s send a packet out of status ,current status:%d ,drop the packet", conn->name_len, conn->name, conn->status);
			return 1;
		}
		//检查名字是否合规
		if (len > 32) {

			//回信不合规名字
			char* buf1 = "Your name is invalid,try again";
			int X = notice(conn, MSG_NOTICE, buf1,strlen(buf1));
			if (X == -1) {
				LOG(LOG_ERROR, conn->fd, "Notice error");
				return -1;
			}

			//再次要求注册
			char* buf2 = "Please enter your name:";
			X = notice(conn, MSG_REGIS, buf2,strlen(buf2));
			if (X == -1) {
				LOG(LOG_ERROR, conn->fd, "Notice error");
				return -1;
			}
			return 1;
		}
		//[len][MSG_REGIS][NAME]
		memcpy(conn->name, conn->rcbuf + 4 + 1, len);
		conn->name_len = len;
		LOG(LOG_DEBUG, conn->fd, "Client regis name:%.*s,status %d -> STA_READY", len, conn->rcbuf + 5, conn->status);
		conn->status = STA_READY;
		
		ready_connect_num++;

		//回应确认登录状态
		char buf[MAX_NAME + 8];
		memcpy(buf, "Welcome ", 8);
		memcpy(buf + 8, conn->name, conn->name_len);
		notice(conn, MSG_RECOGISE, buf, conn->name_len + 8);
		return 1;
	}
	else if (type == MSG_CHAT) {
		chat_packet_num++;
		//若为未注册，则不可发送消息，且消息要被消费
		if (conn->status != STA_READY) {//状态不符合消息管制，拒收丢弃
			infraction_packet_num++;
			LOG(LOG_INFO, conn->fd, "Client:%.*s send a packet out of status ,current status:%d ,drop the packet", conn->name_len, conn->name, conn->status);
			return 1;
		}
		//[len1][type][msg] --> [len2][type][name_len][name][msg]
		//length数据包全长 body_len拼装后数据体长度 len原数据包数据体长度
		


		//计算新数据体长度
		uint32_t body_len = len + conn->name_len + sizeof(conn->name_len);
		int length = (int)body_len + 5;
		if (length > MAX_PACKET) {
			char* buf = "Your packet is to long,please send a shorter packet!";
			notice(conn, MSG_NOTICE, buf,strlen(buf));
			return 1;
		}
		body_len = htonl(body_len);

		//开始构造新数据包
		char buf[SDBUF_SIZE];
		char* p = buf;

		//制作新消息头
		memcpy(p, &body_len, sizeof(body_len));
		p += sizeof(body_len);

		//放入type
		*p = MSG_CHAT;
		p += 1;

		//放入用户名长度（转大端序）
		uint32_t namelen = htonl(conn->name_len);
		memcpy(p, &namelen, sizeof(namelen));
		p += sizeof(namelen);

		//放入用户名
		memcpy(p, conn->name, conn->name_len);
		p += conn->name_len;

		//放入消息
		memcpy(p, conn->rcbuf + 5, len);
		p += len;

		LOG(LOG_DEBUG,conn->fd,"%.*s:%.*s", conn->name_len, buf + 9, ntohl(body_len) - 4 - conn->name_len, buf + 4 + 1 + 4 + conn->name_len);
		
		//群拷贝，给每个可用连接拷贝一份数据
		uint64_t msg_cpy_start_time = current_us();
		for (int i = 0; i < MAX_CLIENTS; i++) {
			//检查链接状态
			if (conns[i].status == STA_READY) {
				//检查槽位是否有链接并且不是发送者本身
				if (conns[i].fd != -1 && conns[i].fd != conn->fd) {
					int cpy_result = msg_cpy(buf, length, &conns[i]);
					if (cpy_result == 1)msg_cpy_success_num++;
					else if (cpy_result == -2)msg_cpy_drop_num++;
					else if (cpy_result == -1) {
						LOG(LOG_DEBUG, conn->fd, "Client:%.*s fail in msg_cpy,status %d -> STA_ERROR", conn->name_len, conn->name, conn->status);
						 conns[i].status = STA_ERROR;
						report(&conns[i]);
					}
				}
			}
		}
		msg_cpy_time += current_us() - msg_cpy_start_time;
		return 1;
	}
	else if (type == MSG_TEST) {
		if (conn->status != STA_READY)return -1;//如果申请成功，就成测试机，不成功就被挂断
		LOG(LOG_INFO, conn->fd, "Client:%.*s switch to test_client,no longer receive broadcast,status %d -> STA_TEST", conn->name_len, conn->name, conn->status);
		conn->status = STA_TEST;
		return 1;
	}
}

//服务器特供回信,函数签名为[连接][Type][char*数据][数据长度]，函数内部会根据这些信息自动构成数据包并填入sdbuf
//返回1为执行成功，-1为致命失败，返回-2代表任务失败sdbuf已满，返回值依据msg_cpy
int notice(Conn* conn, uint8_t type, const char* buf, int Len){

	char packet[SDBUF_SIZE];
	char* p = packet;

	//构造消息头
	uint32_t len = htonl(Len);
	memcpy(p, &len, sizeof(len));
	p += sizeof(len);

	//注册消息类型
	*p = type;
	p += 1;

	//注入消息体
	memcpy(p, buf, Len);
	p += Len;

	int x = msg_cpy(packet, Len + 1 + sizeof(len), conn);

	return x;
}

//批量accept连接
//原理与与非阻塞IO相同，反复执行accept，直达EAGAIN||EWOULDBLOCK
//每次就先accept一个连接，再尝试插入conns名单，如果插入失败就close该连接，如果成功就放入epoll池子中，并写特供回执
void accept_client(Conn* conn) {
	while (1) {
		int client_fd = accept(conn->fd, NULL, NULL);
		if (client_fd < 0) {
			//所有连接都已经连接了，缓冲区为空，触发EAGAIM或EWOULDBLOCK
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				break;
			}
			//被系统打断就重试
			if (errno == EINTR) {
				continue;
			}
			perror("accept");
			LOG(LOG_ERROR, client_fd, "accept error");
			break;
		}

		accept_num++;

		//创建新链接，初始化链接，并将新链接放入conns
		Conn* new_conn = conn_insert(client_fd);
		//如果连接的客户端满了，直接断开这个连接，并继续循环执行，以此断开全部无法加入的连接
		if (new_conn == NULL) {
			LOG(LOG_WARN, client_fd, "Connection is full,drop connection");
			conns_full_close_num++;
			close(client_fd);
			continue;
		}

		//设置非阻塞IO
		set_nonblock(client_fd);

		//放入epoll
		struct epoll_event cli;
		cli.data.ptr = new_conn;
		cli.events = (EPOLLIN | EPOLLRDHUP);
		epoll_ctl(epfd, EPOLL_CTL_ADD, client_fd, &cli);

		//新连接就绪
		LOG(LOG_INFO, client_fd, "Client:%d connected,status STA_DISCONNECT -> %d", client_fd, new_conn -> status);

		//特供回信:要求注册
		char* buf = "Please enter your name:";
		int X = notice(new_conn, MSG_REGIS, buf,strlen(buf));
		if (X == -1) {
			LOG(LOG_ERROR, new_conn->fd, "Unable to notice,status %d -> STA_ERROR",new_conn->status);
			new_conn->status = STA_ERROR;
			report(new_conn);
		}

		set_nodelay(new_conn);
	}
}

//SIGINT信号屏蔽与其signalfd的创建
int signalfd_create() {
	//创建信号集
	sigset_t sig;
	sigemptyset(&sig);
	sigaddset(&sig, SIGINT);

	//阻塞SIGINT
	sigprocmask(SIG_BLOCK, &sig, NULL);

	//创建signalfd
	int sigfd = signalfd(-1, &sig, SFD_NONBLOCK | SFD_CLOEXEC);

	return sigfd;
}

int main() {
	//遇到信号EPIPE就忽略
	signal(SIGPIPE, SIG_IGN);

	//设置日志等级
	log_set_level(LOG_INFO);

	//创建服务器文件描述符，IPV4,TCP协议
	int server_fd = socket(AF_INET, SOCK_STREAM, 0);
	//创建IP,IPV4，端口8888（转网络短型），监视所有网口
	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons(8888);
	addr.sin_addr.s_addr = INADDR_ANY;

	//启用快速重启
	int opt = 1;
	if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
		perror("setsockopt");
		LOG(LOG_ERROR, server_fd, "setsockopt error");
	}

	//绑定IP与服务器接口
	if ((bind(server_fd, (struct sockaddr*)&addr, sizeof(addr))) < 0) {
		perror("bind");
		LOG(LOG_ERROR, server_fd, "bind error");
		return 1;
	}
	//建立监听，accept等待队列128
	if ((listen(server_fd, 128)) < 0) {
		perror("listen");
		LOG(LOG_ERROR, server_fd, "listen error");
		return 1;
	}

	//连接名单，初始化
	for (int i = 0; i < MAX_CLIENTS; i++) {
		conns[i].fd = -1;
		conns[i].sdlen = 0;
		conns[i].rclen = 0;
		conns[i].status = STA_DISCONNECT;
	}

	//初始化失效名单
	for (int i = 0; i < MAX_CLIENTS; i++) {
		fail_list[i] = NULL;
	}

	//设置服务器接听链接非阻塞，可以一口气接听多个连线
	set_nonblock(server_fd);

	//epoll TL建立
	epfd = epoll_create(1);

	//接听线路初始化
	//创建一个独立的服务器链接
	Conn server_conn;
	server_conn.fd = server_fd;
	server_conn.rclen = 0;
	server_conn.sdlen = 0;
	server_conn.status = STA_DISCONNECT;
	//初始化一个epoll实例，用来将服务器接听口放进epoll
	struct epoll_event ev;
	//原先的实例event.data.fd改成event.data.ptr，将conn直接放入ptr，将conn整个数据结构作为实例的成员
	ev.data.ptr = &server_conn;
	ev.events = EPOLLIN;
	//将这个服务器实例放入epoll，当server_fd触发这个实例里要求的事件EPOLLIN的时候，将server_fd对应的实例ev放入events名单里
	epoll_ctl(epfd, EPOLL_CTL_ADD, server_fd, &ev);


	//服务器关闭路线初始化
	//创建signalfd
	int sigfd = signalfd_create();
	//创建对应conn连接
	Conn signalfd_conn;
	signalfd_conn.fd = sigfd;
	//放入epoll实例
	struct epoll_event signalfd_ev;
	signalfd_ev.data.ptr = &signalfd_conn;
	signalfd_ev.events = EPOLLIN;
	epoll_ctl(epfd, EPOLL_CTL_ADD, sigfd, &signalfd_ev);

	//创建事件列表
	struct epoll_event events[MAX_EVENTS];

	LOG(LOG_INFO, server_fd, "Server Online");

	/*
	当前所有的实例结构如下：
	ev.events == EPOLLIN,EPOLLOUT
	ev.data.ptr == Conn*
	Conn：fd，sdbuf，sdlen，rcbuf，rclen，status

	文件描述符fd连接为 fd -> Conn* -> ev.data.ptr
	*/

	bool is_start = false;
	uint64_t work_start_time = 0;
	uint64_t epoll_wait_start = 0;
	uint64_t tmp_epoll_wait_time = 0;

	while (1) {
		
		if (is_start == true)epoll_wait_start = current_us();

		int n = epoll_wait(epfd, events, MAX_EVENTS, -1);

		if(is_start == true)tmp_epoll_wait_time = current_us() - epoll_wait_start;

		//在收到第一个轮事件后，记忆一次时间，只记忆一次
		if (is_start == false) {
			work_start_time = current_us();
			is_start = true;
		}

		if (n < 0) {
			if (errno == EINTR)continue;
			perror("epoll_wait");
			LOG(LOG_ERROR, server_fd, "epoll_wait error");
			continue;
		}

		//遍历每个事件，逐个完成
		for (int i = 0; i < n; i++) {
			Conn* conn = events[i].data.ptr;
			
			//新连接请求
			if (conn == &server_conn) {
				uint64_t accept_start_time = current_us();
				accept_client(conn);
				accept_client_time += current_us() - accept_start_time;
			}
			//是否为信号fd，如果是，则进入终结模式
			//优雅退出待完善
			else if (conn == &signalfd_conn) {

				//检测到signalfd时，与本次实例且该实例前面可能还有同events组的其他事件，退出时需要统一处理，进行flush
				flush_all();

				/*
				long long extra_flush_num = 0;			//在msg_cpy中额外进行flush的次数
				long long msg_cpy_drop_num = 0;			//因为sdbuf积满而无法完整填充数据包而丢包的次数
				long long msg_cpy_success_num = 0;		//正常完成sdbuf数据包填充的次数
				*/
				
				printf("自第一次收到事件至最后一次收到非关闭服务器的请求，总用时：%.Lf\n", work_time);
				printf("空等与拉取事件用时：%Lf\n连接客户端并进行第一段初始化所用的时间占比：%Lf\n处理客户端请求用时占比：%Lf\n事件轮次后进行刷新客户端发送缓冲区用时占比：%Lf\n延迟关闭机制进行统一连接管理用时：%Lf\n",
					epoll_wait_time / work_time, accept_client_time / work_time, epollin_time / work_time, flush_all_time / work_time, fail_list_process_time / work_time);
				printf("===========================================================================\n");
				printf("在处理客户端请求中，两项核心工作用时占比\n");
				printf("将数据从内核缓冲区录入用户态缓冲区用时占比:%Lf\n具体处理数据包用时占比:%Lf\n", recv_time / epollin_time, packet_using_time / epollin_time);
				printf("===========================================================================\n");
				printf("处理各项数据包占比\n");
				printf("登录注册类请求数据包用时占比：%Lf\n聊天类型数据包占比：%Lf，其中进行群播复制用时占比：%Lf\n",
					regis_packet_time / packet_using_time, chat_packet_time / packet_using_time, msg_cpy_time / chat_packet_time);
				printf("===========================================================================\n");
				printf("本次运行总计如下\n");
				printf("总共有%lld个客户端进行了连接\n%lld个连接因服务器满员而被拒接，%lld个连接完成了注册\n正常断开的连接个数为%lld，%lld个连接因为致命失败而断开连接，%lld个连接因为违法而被断开\n\n",
					accept_num, conns_full_close_num, ready_connect_num, normal_disconnect_num, error_disconnect_num, ilegal_disconnect_num);
				printf("收到的全部数据包分类如下：\n");
				printf("空数据包个数:%lld\n超载包个数:%lld\n合法包个数:%lld\n未知类型数据包:%lld\n\n",
					empty_packet_num, oversize_packet_num, legal_packet_num, unknow_type_packet_num);
				printf("其中合法包的具体分类\n");
				printf("注册包：%lld，聊天数据包：%lld，违规包：%lld\n\n", regis_packet_num, chat_packet_num, infraction_packet_num);
				printf("群播的结构分布");
				printf("因为用户态发送缓冲区积满而额外进行flush的次数：%lld\n因积满且刷新后仍无法填充数据包而进行丢包的次数为：%lld，成功完成数据包填充的次数为：%lld，丢包率%lld\n",
					extra_flush_num, msg_cpy_drop_num, msg_cpy_success_num, msg_cpy_drop_num / (msg_cpy_drop_num + msg_cpy_success_num));



				LOG(LOG_INFO, server_fd, "Server offline");

				close(server_fd);

				return 0;
			}
			//已连接客户端请求
			else {
				if (conn->fd == -1)continue;

				int e = events[i].events;
				//对端异常关闭
				if (e & (EPOLLERR | EPOLLHUP)) {
					//获取异常socket属性
					int err = 0;
					socklen_t elen = sizeof(err);
					getsockopt(conn->fd, SOL_SOCKET, SO_ERROR, &err, &elen);

					LOG(LOG_ERROR, conn->fd, "Client %d %s,status to STA_ERROR", conn->fd, err ? strerror(err) : "hang up");
					conn->status = STA_ERROR;
					report(conn);
				}

				//客户端发送消息
				uint64_t epollin_start = current_us();
				if (e & EPOLLIN && conn->fd != -1)handler(conn);
				epollin_time += current_us() - epollin_start;

				//向客户端发送消息
				if (e & EPOLLOUT && conn->fd != -1) {
					//如果没有EPOLLOUT，在没有客户端发数据的情况下就永远不可能进行flush_all，堵在用户态的数据就卡死了
					//当前EPOLLOUT不做任何工作，只作为唤醒器，工作由轮末的flush_all进行
				}

				//客户端正常挂断（未触发EPOLLIN特殊情况兜底）
				//必须要添加非EPOLLIN情况判断，客户端发送Fin后系统会立刻上报EPOLLIN|EPOLLRDHUP
				//如果内核缓冲区的数据还没被读取完，而我们直接通过EPOLLRDHUP关闭链接，会导致内核缓冲区的数据丢失
				if (e & EPOLLRDHUP && conn->fd != -1 && !(e & EPOLLIN )) {
					LOG(LOG_INFO, conn->fd, "Client:Name:%.*s disconnect,status %d -> STA_DISCONNECT", conn->name_len, conn->name, conn->status);
					conn->status = STA_DISCONNECT;
					report(conn);
				}
			}
		}

		//先进行缓冲区刷新再进入清理环节，缓冲区刷新时可能报告失败连接
		uint64_t flush_all_start = current_us();
		flush_all();
		flush_all_time += current_us() - flush_all_start;

		//事件响应轮结束，故障链接统一清理
		uint64_t fail_list_start_time = current_us();
		for (int i = 0; i < MAX_CLIENTS; i++) {
			if (fail_list[i] != NULL) {
				clean(fail_list[i]);
				fail_list[i] = NULL;
			}
			else if (fail_list[i] == NULL)break;
		}
		fail_list_process_time += current_us() - fail_list_start_time;

		work_time = current_us() - work_start_time;
		
		epoll_wait_time += tmp_epoll_wait_time;
	}
}

//计划

//许多模块的返回值过于模糊，需要细分定制，避免语义错误

//程序各处自己修改状态机，这会产生各种时序问题，导致程序迭代更新的难度和需要考虑的东西变得很多，需要制定状态机管理机制

//需要制定完善的客户端规则，根据该规则限制与规范客户端行为与处理方法，完善用户层面问题

//群拷贝部分，需要明确msg_cpy返回值情况，根据返回值情况进行其他工作，比如计数，背压等

//notice实际上有三种情况：任务完成，任务无法完成，致命失败，这三种情况，但只有两种返回值，也只有两种处理方法
//不仅仅是notice，整个项目需要一套完整的问题处理方法，任务完成，sdbuf满了无法写入导致任务失败，连接错误/系统调用错误导致的致命失败，都需要写清楚
//handler和dispatch部分的分工可以做成dispatch内部自己消化各种任务结果，再通过返回值交还给handler去让负责数据包本身的部分完成自己的任务，让handler善后数据包

//发送机制部分混杂，发送即有flush_all，又有EPOLLOUT，flush_all似乎可以完全替代EPOLLOUT，直接通过检查sdlen是否为0来判断是否还需要再次发送

//需要补充完善的退出机制，服务器程序全生命周期与结构待完善

//当前的连接断开仅仅依赖于TCP层面的断开，没有应用层管理

// 改进发送缓冲区不足时的处理机制，不应该再默认丢包
// 此改进可以解决notice不保证送达的问题，更从根源上解决此类“目的不一定达成，运行一定完成”的问题

//完善状态机，补充类型，宏定义，状态机机制为状态检测判别连接的权限范围，而不直接根据状态执行业务
//目前conn->fd与conn->status:STA_DISCONNECT有部分重合，语义与作用待明确
//清理机制有部分混杂，如已经断开的连接会被标记为STA_DISCONNECT，而clean内又会再标记为STA_DISCONNEC，普通的空位的status也会标记为STA_DISCONNECT
//需要注意与延迟退出机制的配合

// 增加半包链接的心跳程序
 
// 安排压力测试
 
// 优化sdbuf成双指针

//思考
//我要怎样对齐服务器与客户端的协议

//我要好好想想整个结构，整个流程，每个模块的分工，这些是否合理，是否必要，这么设计有什么作用，为什么要这么做，有什么缺点

//accept_all的工作不仅仅有accept连接，还包括了插入名单、放入epoll、写特供回信工作，这是否合理

//BUG
//accept_all中，当accept失败，直接进行了break，这里需要对应的错误处理