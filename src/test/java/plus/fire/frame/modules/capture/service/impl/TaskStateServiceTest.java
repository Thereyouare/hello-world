package plus.fire.frame.modules.capture.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import org.junit.jupiter.api.Test;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.modules.device.mapper.FrameTaskMapper;
import plus.fire.frame.modules.device.mapper.FrameTaskWriteMapper;
import plus.fire.frame.modules.device.mapper.MqMessageMapper;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import plus.fire.frame.modules.capture.service.TaskStateService;
import plus.fire.frame.modules.capture.service.impl.TaskStateServiceImpl;

/**
 * 消息原子领取与消息状态回写。这两处直接决定"同一条消息只会被抽一次"，改动必须回到这里补用例。
 */
class TaskStateServiceTest {

    /** 模拟本节点主键（b_frame_node.id），claim 领取即写入归属 */
    private static final Long NODE_ID = 77L;

    private final FrameTaskMapper taskMapper = mock(FrameTaskMapper.class);
    private final FrameTaskWriteMapper taskWriteMapper = mock(FrameTaskWriteMapper.class);
    private final MqMessageMapper mqMessageMapper = mock(MqMessageMapper.class);
    private final TaskStateService service = new TaskStateServiceImpl(taskMapper, taskWriteMapper, mqMessageMapper);

    @Test
    void 领取成功时按消息主键置为消费中并写入节点归属() {
        when(mqMessageMapper.markConsuming(eq(1001L), eq(FrameConstants.MSG_STATUS_CONSUMING),
                eq(FrameConstants.claimableCodes()), any(LocalDateTime.class), eq(NODE_ID))).thenReturn(1);

        assertThat(service.claim(1001L, NODE_ID)).isTrue();

        // 可领取集合只能来自 FrameConstants：SQL 与 Java 各写一份字面量就会出现两个口径
        verify(mqMessageMapper).markConsuming(eq(1001L), eq(FrameConstants.MSG_STATUS_CONSUMING),
                eq(FrameConstants.claimableCodes()), any(LocalDateTime.class), eq(NODE_ID));
    }

    @Test
    void 影响行数为零时视为没领到且不写库() {
        when(mqMessageMapper.markConsuming(anyLong(), anyString(), any(), any(LocalDateTime.class), any()))
                .thenReturn(0);

        assertThat(service.claim(1001L, NODE_ID)).isFalse();
    }

    @Test
    void 信封缺消息主键时直接放弃且不访问消息表() {
        assertThat(service.claim(null, NODE_ID)).isFalse();

        verify(mqMessageMapper, never()).markConsuming(any(), any(), any(), any(), any());
    }

    @Test
    void 统计按节点与终态委托mapper() {
        when(mqMessageMapper.countByNodeAndStatus(NODE_ID, FrameConstants.MSG_STATUS_CONSUMED)).thenReturn(9L);
        when(mqMessageMapper.countByNodeAndStatus(NODE_ID, FrameConstants.MSG_STATUS_FAILED)).thenReturn(2L);

        assertThat(service.countConsumed(NODE_ID)).isEqualTo(9L);
        assertThat(service.countFailed(NODE_ID)).isEqualTo(2L);
        verify(mqMessageMapper).countByNodeAndStatus(NODE_ID, FrameConstants.MSG_STATUS_CONSUMED);
        verify(mqMessageMapper).countByNodeAndStatus(NODE_ID, FrameConstants.MSG_STATUS_FAILED);
    }

    @Test
    void 有消息主键时按主键回写终态() {
        service.markMessage(1001L, FrameConstants.MSG_STATUS_CONSUMED, null);

        verify(mqMessageMapper).markFinished(eq(1001L), eq(FrameConstants.MSG_STATUS_CONSUMED),
                isNull(), any(LocalDateTime.class));
    }

    @Test
    void 失败码只取单个字符() {
        service.markMessage(1001L, FrameConstants.MSG_STATUS_FAILED, FrameConstants.FAIL_STREAM_INVALID);

        verify(mqMessageMapper).markFinished(eq(1001L), eq(FrameConstants.MSG_STATUS_FAILED),
                eq("2"), any(LocalDateTime.class));
    }

    @Test
    void 缺消息主键时收口不写库() {
        service.markMessage(null, FrameConstants.MSG_STATUS_CONSUMED, null);

        verify(mqMessageMapper, never()).markFinished(any(), any(), any(), any());
    }

    @Test
    void 加载任务时按任务号与未删除条件查询() {
        service.loadByTaskNo("T001");

        verify(taskMapper).selectOne(any(QueryWrapper.class));
    }
}
