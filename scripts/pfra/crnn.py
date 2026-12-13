import numpy as np, torch, torch.nn as nn, cv2
VOC='0123456789.-/'; C2I={c:i+1 for i,c in enumerate(VOC)}
CH,CW=48,160
class CRNN(nn.Module):
    def __init__(s):
        super().__init__()
        def blk(i,o,p): return [nn.Conv2d(i,o,3,padding=1),nn.BatchNorm2d(o),nn.ReLU()]+([nn.MaxPool2d(p)] if p else [])
        s.cnn=nn.Sequential(*blk(1,32,2),*blk(32,64,2),*blk(64,128,(2,1)),*blk(128,128,(2,1)),*blk(128,128,(3,1)))
        s.rnn=nn.GRU(128,96,bidirectional=True,batch_first=True)
        s.fc=nn.Linear(192,len(VOC)+1)
    def forward(s,x):                       # x: B,1,48,160
        f=s.cnn(x)                          # B,128,1,40
        f=f.squeeze(2).permute(0,2,1)
        o,_=s.rnn(f); return s.fc(o)        # B,T,V
def decode(lp):
    out=[]
    for seq in lp.argmax(-1).tolist():
        s,p=[],0
        for k in seq:
            if k!=p and k: s.append(VOC[k-1])
            p=k
        out.append(''.join(s))
    return out
def conf(lp):
    """min over emitted steps of max prob (rough sequence confidence)"""
    pr=lp.softmax(-1).max(-1).values
    return pr.min(1).values
def to_tensor(imgs):
    a=np.stack(imgs).astype(np.float32)/255.
    return torch.from_numpy(1-a)[:,None]
def augment(im,rng):
    h,w=im.shape
    a=rng.uniform(-3,3); sc=rng.uniform(0.9,1.1); sh=rng.uniform(-0.15,0.15)
    M=cv2.getRotationMatrix2D((w/2,h/2),a,sc); M[0,1]+=sh; M[0,2]+=rng.uniform(-6,6); M[1,2]+=rng.uniform(-3,3)
    im=cv2.warpAffine(im,M,(w,h),borderValue=255)
    if rng.random()<0.3: im=cv2.erode(im,np.ones((2,2),np.uint8))
    elif rng.random()<0.3: im=cv2.dilate(im,np.ones((2,2),np.uint8))
    g=rng.uniform(0.6,1.4); im=np.clip(255-(255-im.astype(np.float32))*g+rng.normal(0,6,im.shape),0,255).astype(np.uint8)
    return im
