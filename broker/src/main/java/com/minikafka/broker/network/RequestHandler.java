package com.minikafka.broker.network;

import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RequestHandler extends SimpleChannelInboundHandler<RequestFrame> {

    private static final Logger log = LoggerFactory.getLogger(RequestHandler.class);

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        log.info("Client connected from {}", ctx.channel().remoteAddress());
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        log.info("Client disconnected from {}", ctx.channel().remoteAddress());
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RequestFrame request) {
        ResponseFrame response = new ResponseFrame(request.correlationId(), ErrorCode.NONE, null);
        ctx.writeAndFlush(response);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.warn("Closing connection from {}: {}", ctx.channel().remoteAddress(), cause.getMessage());
        ctx.close();
    }
}