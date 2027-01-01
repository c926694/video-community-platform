import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { interactionApi } from '../../api/interaction'
import { VideoActionBar } from './VideoActionBar'

describe('VideoActionBar 点赞投币收藏与三连', () => {
  it('余额不足点击投币弹出明确提醒', async () => {
    const coinSpy = vi.spyOn(interactionApi, 'coinVideo')

    render(
      <VideoActionBar
        bvid="BV1Test01"
        stat={{
          play_count: 10,
          danmaku_count: 2,
          like_count: 3,
          coin_count: 0,
          favorite_count: 1,
          share_count: 0,
          comment_count: 0,
        }}
        interaction={{
          liked: false,
          coin_count: 0,
          favorited: false,
          favorite_folder_ids: [],
          coin_balance: 0,
          watch_progress: null,
        }}
        isAuthor={false}
        isLoggedIn={true}
        onRequireLogin={vi.fn()}
        onInteractionChange={vi.fn()}
        onStatDelta={vi.fn()}
        onCoinBalanceChange={vi.fn()}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: '投币' }))
    fireEvent.click(screen.getByRole('button', { name: '确认投币' }))

    await waitFor(() => {
      expect(screen.getByTestId('interaction-toast')).toHaveTextContent('硬币余额不足')
    })
    expect(coinSpy).not.toHaveBeenCalled()
  })

  it('点击点赞立即乐观更新状态与计数且不阻塞后端返回', async () => {
    let resolveLike: (value: { liked: boolean; delta: number }) => void = () => {}
    const likeSpy = vi.spyOn(interactionApi, 'likeVideo').mockImplementation(
      () =>
        new Promise((resolve) => {
          resolveLike = resolve
        }),
    )
    const onInteractionChange = vi.fn()
    const onStatDelta = vi.fn()

    render(
      <VideoActionBar
        bvid="BV1Test02"
        stat={{
          play_count: 10,
          danmaku_count: 2,
          like_count: 3,
          coin_count: 0,
          favorite_count: 1,
          share_count: 0,
          comment_count: 0,
        }}
        interaction={{
          liked: false,
          coin_count: 0,
          favorited: false,
          favorite_folder_ids: [],
          coin_balance: 5,
          watch_progress: null,
        }}
        isAuthor={false}
        isLoggedIn={true}
        onRequireLogin={vi.fn()}
        onInteractionChange={onInteractionChange}
        onStatDelta={onStatDelta}
        onCoinBalanceChange={vi.fn()}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: '点赞或长按一键三连' }))

    expect(onInteractionChange).toHaveBeenCalledWith(expect.objectContaining({ liked: true }))
    expect(onStatDelta).toHaveBeenCalledWith({ like_count: 1 })
    expect(likeSpy).toHaveBeenCalledWith('BV1Test02')

    resolveLike({ liked: true, delta: 1 })
    likeSpy.mockRestore()
  })
})
